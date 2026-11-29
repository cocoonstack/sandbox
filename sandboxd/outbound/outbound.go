// Package outbound gives each sandbox its way out: the doors its guest dials, the egress proxy behind them, and the egress-lane NIC lock.
package outbound

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/egress"
	"github.com/cocoonstack/sandbox/sandboxd/engine"
	"github.com/cocoonstack/sandbox/sandboxd/netfilter"
	"github.com/cocoonstack/sandbox/sandboxd/tunnet"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

// Engine is the VM engine surface the host needs: a VM's tap, a guest's lane verdict and egress root, and its tun0.
type Engine interface {
	Inspect(ctx context.Context, name string) (types.VMRecord, bool, error)
	MarkLane(ctx context.Context, vsockSocket string, lane types.NetRoute) error
	InstallCACert(ctx context.Context, vsockSocket string, certPEM []byte) error
	TunUp(ctx context.Context, vsockSocket string) error
	TunDown(ctx context.Context, vsockSocket string) error
}

// TapFunc applies or drops the nft lock on one tap.
type TapFunc func(tap string) error

// VerdictFunc judges a destination the way the internal-address guard does.
type VerdictFunc func(ip netip.Addr, port uint16) (bool, error)

// Options wires a Host to the node: its engine, the live egress view, and where events go.
type Options struct {
	Engine Engine
	View   func() *View
	Record func(ctx context.Context, id, tenant string, ev egress.Event)
	// RecordDNS takes one event per guest DNS query.
	RecordDNS func(ctx context.Context, id, tenant string, ev DNSEvent)
	Transfer  func(ctx context.Context, id, tenant string, ev egress.Event, sent, received int64)
	CA        *egress.CA
	// LockNIC nft-locks egress-lane NICs, which only a node with bridges has.
	LockNIC    bool
	RecordEnds bool
	NoRxSplice bool
	// Router carries the advanced network mode; nil when the node has no tun block.
	Router   *tunnet.Router
	Flow     func(ctx context.Context, id, tenant, profile string, r tunnet.FlowRecord)
	TunBytes func(sb *types.Sandbox, used int64)
	// TunState reads the claim's tun fields under the owner's lock.
	TunState func(sb *types.Sandbox) TunState
	// EgressLimit reads the claim's bandwidth cap under the owner's lock.
	EgressLimit func(sb *types.Sandbox) types.EgressLimit
	Fenced      func() bool
	Rebooted    func(ctx context.Context, sb *types.Sandbox, bootID string)
	Armed       func(ctx context.Context, sb *types.Sandbox)
	// Dial, Verdict, Lock, Unlock, Sweep and Nameservers default to the internal-address guard, netfilter and /etc/resolv.conf; tests swap them.
	Dial        egress.DialFunc
	Verdict     VerdictFunc
	Lock        TapFunc
	Unlock      TapFunc
	Sweep       func(keep map[string]bool) error
	Nameservers func() []string
}

// Host holds every sandbox's doors and NIC lock; it guards its own state, never the caller's.
type Host struct {
	o            Options
	self         atomic.Pointer[[]netip.Addr]
	ns           atomic.Pointer[nameserverList]
	dnsMalformed atomic.Uint64
	bootOnce     sync.Once

	mu       sync.Mutex
	doors    map[string]*doors
	prebound map[string]*doors
	boots    map[string]*net.UnixListener
	preboots map[string]*net.UnixListener
	taps     map[string]string
	bootQ    []queuedBoot

	// limitMu orders each read of a claim's cap with its apply, so an older read never lands last.
	limitMu sync.Mutex
}

func New(o Options) *Host {
	h := &Host{
		o: o, doors: map[string]*doors{}, prebound: map[string]*doors{}, taps: map[string]string{},
		boots: map[string]*net.UnixListener{}, preboots: map[string]*net.UnixListener{},
	}
	h.RefreshSelf()
	if h.o.Lock == nil {
		h.o.Lock = netfilter.Lock
	}
	if h.o.Unlock == nil {
		h.o.Unlock = netfilter.Unlock
	}
	if h.o.Sweep == nil {
		h.o.Sweep = netfilter.SweepExcept
	}
	if h.o.Dial == nil {
		h.o.Dial = newDialer(h.verdict).DialContext
	}
	if h.o.Verdict == nil {
		h.o.Verdict = h.verdict
	}
	if h.o.Nameservers == nil {
		h.o.Nameservers = h.nameservers
	}
	return h
}

// Arm locks an egress-lane NIC, then serves the proxy: fail-closed, never a free NIC.
func (h *Host) Arm(ctx context.Context, sb *types.Sandbox) error {
	if err := h.lockNIC(ctx, sb); err != nil {
		return err
	}
	return h.ArmProxy(ctx, sb)
}

// ArmProxy replaces the boot door, then serves the proxy on the pre-bound doors, binding them when refill could not, once the effective policy permits anything.
func (h *Host) ArmProxy(ctx context.Context, sb *types.Sandbox) error {
	return h.armProxy(ctx, sb, listenUnix)
}

// ArmBoot serves only the boot door, for a guest that announces its boot before ArmProxy runs.
func (h *Host) ArmBoot(ctx context.Context, sb *types.Sandbox) {
	h.mu.Lock()
	boot, displaced := h.takeBootLocked(sb)
	h.mu.Unlock()
	closeBoot(displaced)
	h.armBoot(ctx, sb, boot, listenUnix)
}

// Prebind binds a warm VM's doors at refill, so a claim only has to start serving them.
func (h *Host) Prebind(ctx context.Context, sb *types.Sandbox) {
	if sb.VsockSocket == "" {
		return
	}
	logger := log.WithFunc("outbound.Prebind")
	if boot, err := listenUnix(engine.DoorPath(sb.VsockSocket, engine.BootPort)); err != nil {
		logger.Warnf(ctx, "pre-bind the boot door of %s: %v; the claim binds it instead", sb.VMName, err)
	} else {
		h.mu.Lock()
		h.preboots[sb.VMName] = boot
		h.mu.Unlock()
	}
	policy := h.o.View().poolEgress[sb.Key]
	if policy == nil {
		return
	}
	d, err := bindDoors(sb.VsockSocket, *policy, bindUnix)
	if err != nil {
		logger.Warnf(ctx, "pre-bind %s: %v; the claim binds instead", sb.VMName, err)
		return
	}
	h.mu.Lock()
	h.prebound[sb.VMName] = d
	h.mu.Unlock()
}

// ClosePrebound drops the doors bound for a warm VM that is going away or will not be served.
func (h *Host) ClosePrebound(name string) {
	h.mu.Lock()
	d, boot := h.prebound[name], h.preboots[name]
	delete(h.prebound, name)
	delete(h.preboots, name)
	h.mu.Unlock()
	if d != nil {
		d.close()
	}
	closeBoot(boot)
}

// Disarm tears down a sandbox's doors, and its NIC lock only when the VM is removed.
func (h *Host) Disarm(id string, removed bool) {
	h.mu.Lock()
	d, boot := h.doors[id], h.boots[id]
	delete(h.doors, id)
	delete(h.boots, id)
	var tap string
	if removed {
		tap = h.taps[id]
		delete(h.taps, id)
	}
	t := d.takeTun()
	h.mu.Unlock()
	closeBoot(boot)
	if d != nil {
		d.close()
		h.dropTun(t)
	}
	if tap != "" {
		_ = h.o.Unlock(tap)
	}
}

// SetEgressLimit moves sb's armed proxy and packet door onto its current bandwidth cap.
func (h *Host) SetEgressLimit(sb *types.Sandbox) {
	h.limitMu.Lock()
	defer h.limitMu.Unlock()
	h.mu.Lock()
	d := h.doors[sb.ID]
	var addr netip.Addr
	if d != nil && d.tun != nil {
		addr = d.tun.addr
	}
	h.mu.Unlock()
	if d == nil {
		return
	}
	l := h.o.EgressLimit(sb)
	d.proxy.SetLimit(l)
	if addr.IsValid() {
		h.o.Router.SetRates(addr, float64(l.TxBytesPerSecond), float64(l.RxBytesPerSecond))
	}
}

func (h *Host) DropTunnels(ids []string) {
	var proxies []*egress.Proxy
	h.mu.Lock()
	for _, id := range ids {
		if d := h.doors[id]; d != nil {
			proxies = append(proxies, d.proxy)
		}
	}
	h.mu.Unlock()
	for _, p := range proxies {
		p.DropTunnels()
	}
}

// DNSMalformed counts guest DNS queries dropped as malformed, with the connection that carried each.
func (h *Host) DNSMalformed() uint64 {
	return h.dnsMalformed.Load()
}

// Reloaded follows a view swap: live proxies drop their pooled connections, and claims of a pool whose tun switch went off lose their packet path.
func (h *Host) Reloaded() {
	v := h.o.View()
	var off []*tunDoor
	h.mu.Lock()
	live := slices.DeleteFunc(slices.Collect(maps.Values(h.doors)), func(d *doors) bool { return d == nil })
	for _, d := range live {
		if d.tun != nil && !v.Tun(d.tun.sb.PolicyKey()) {
			off = append(off, d.takeTun())
		}
	}
	h.mu.Unlock()
	for _, d := range live {
		d.proxy.ResetPools()
	}
	for _, t := range off {
		h.dropTun(t)
		h.tunDown(t.sb.ID, h.o.TunState(t.sb).Sock)
	}
}

// KeepLock records sandbox id's locked tap, so its removal unlocks it.
func (h *Host) KeepLock(id, tap string) {
	h.mu.Lock()
	h.taps[id] = tap
	h.mu.Unlock()
}

// UnlockTap drops tap's lock, for a removed VM no sandbox tracks.
func (h *Host) UnlockTap(tap string) error {
	return h.o.Unlock(tap)
}

// Route is how sb's guest reaches the network now: its own NIC, the proxy behind a bound door, or nothing.
func (h *Host) Route(sb *types.Sandbox) types.NetRoute {
	if h.Lane(sb.Key) == types.NetRouteDirect {
		return types.NetRouteDirect
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.doors[sb.ID] != nil {
		return types.NetRouteRelay
	}
	return types.NetRouteNone
}

// Lane is the verdict a guest receives; the none lane has no NIC to route through and gets none.
func (h *Host) Lane(key types.PoolKey) types.NetRoute {
	switch {
	case key.Net != types.NetEgress:
		return ""
	case h.LocksNIC(key):
		return types.NetRouteRelay
	default:
		return types.NetRouteDirect
	}
}

// LocksNIC reports whether key's VMs get an nft-locked NIC.
func (h *Host) LocksNIC(key types.PoolKey) bool {
	return h.o.LockNIC && key.Net == types.NetEgress
}

// LockedTaps lists the taps a lock already holds, nil when this node locks no NIC.
func (h *Host) LockedTaps() (map[string]bool, error) {
	if !h.o.LockNIC {
		return nil, nil
	}
	return netfilter.LockedTaps()
}

// Relock locks a restarted node's egress-lane claim to tap again and re-marks its guest's lane.
func (h *Host) Relock(ctx context.Context, sb *types.Sandbox, tap string) error {
	if err := h.o.Lock(tap); err != nil {
		return err
	}
	return h.markLane(ctx, sb.Key, sb.VsockSocket)
}

// Sweep drops every egress table whose tap keep does not name; a node that locks no NIC leaves the tables alone.
func (h *Host) Sweep(keep map[string]bool) error {
	if !h.o.LockNIC {
		return nil
	}
	return h.o.Sweep(keep)
}

// PrepareGuest tells a new guest its lane and, when v intercepts key, installs the egress root.
func (h *Host) PrepareGuest(ctx context.Context, v *View, key types.PoolKey, sock string) error {
	if err := h.markLane(ctx, key, sock); err != nil {
		return err
	}
	if v.Intercepts(key) {
		if err := h.o.Engine.InstallCACert(ctx, sock, h.o.CA.CertPEM()); err != nil {
			return fmt.Errorf("install egress ca: %w", err)
		}
	}
	return nil
}

// CAFingerprint is the egress root's fingerprint, or "" when the node intercepts nothing.
func (h *Host) CAFingerprint() string {
	if h.o.CA == nil {
		return ""
	}
	return h.o.CA.Fingerprint()
}

// RefuseInterceptOn turns intercept on only for a key whose guests can trust the CA: one the node has not served, with the CA loaded at boot.
func (h *Host) RefuseInterceptOn(old, next *View, served func(types.PoolKey) bool) error {
	for _, key := range slices.SortedFunc(maps.Keys(next.poolEgress), types.PoolKey.Compare) {
		if old.Intercepts(key) || !next.Intercepts(key) {
			continue
		}
		switch {
		case h.o.CA == nil:
			return fmt.Errorf("pool %s turns intercept on, which needs egress_ca loaded at boot: restart", key.Template)
		case served(key):
			return fmt.Errorf("pool %s turns intercept on, but its guests do not trust the CA: use a new pool key", key.Template)
		}
	}
	return nil
}

func (h *Host) armProxy(ctx context.Context, sb *types.Sandbox, bindBoot unixBinder) error {
	h.o.Armed(ctx, sb)
	h.mu.Lock()
	boot, displacedBoot := h.takeBootLocked(sb)
	d, displaced := h.prebound[sb.VMName], h.doors[sb.ID]
	delete(h.prebound, sb.VMName)
	h.doors[sb.ID] = nil
	stale := displaced.takeTun()
	h.mu.Unlock()
	closeBoot(displacedBoot)
	if displaced != nil {
		displaced.close()
		h.dropTun(stale)
	}
	h.armBoot(ctx, sb, boot, bindBoot)
	v := h.o.View()
	policy, ok := v.Resolve(sb)
	if !ok || sb.VsockSocket == "" {
		h.dropReservation(h.doors, sb.ID)
		if d != nil {
			d.close()
		}
		if sb.TunAddr.IsValid() && sb.VsockSocket != "" {
			h.tunDown(sb.ID, sb.VsockSocket)
		}
		return nil
	}
	id, tenant := sb.ID, sb.Tenant
	evCtx := context.WithoutCancel(ctx)
	ca := h.o.CA
	if !v.Intercepts(sb.PolicyKey()) {
		ca = nil
	}
	c := newClaim(h, sb, v, policy)
	proxy := egress.New(c, c, ca, c, func(ev egress.Event) { h.o.Record(evCtx, id, tenant, ev) }, sb)
	if h.o.RecordEnds {
		proxy.RecordEnds()
	}
	if h.o.NoRxSplice {
		proxy.NoRxSplice()
	}
	if v.usageBytes {
		proxy.OnTransfer(func(ev egress.Event, sent, received int64) { h.o.Transfer(evCtx, id, tenant, ev, sent, received) })
	}
	if d != nil && (!d.serves(policy) || d.listen() != nil) {
		d.close()
		d = nil
	}
	if d == nil {
		var err error
		if d, err = bindDoors(sb.VsockSocket, policy, listenUnix); err != nil {
			h.dropReservation(h.doors, id)
			return err
		}
	}
	d.srv = proxy.Server()
	d.proxy = proxy
	if v.usageEvery > 0 {
		proxy.ReportEvery(v.usageEvery)
	}
	if d.dns != nil {
		d.resolver = newResolver(evCtx, h, c.fenced, func(ev DNSEvent) { h.o.RecordDNS(evCtx, id, tenant, ev) })
	}
	if !h.publishReserved(h.doors, id, d) {
		d.close()
		return nil
	}
	h.SetEgressLimit(sb)
	go func() { _ = d.srv.Serve(d.ln) }()
	if d.socks != nil {
		go proxy.ServeSOCKS(evCtx, d.socks)
	}
	if d.resolver != nil {
		go d.resolver.serve(d.dns, false)
		go d.resolver.serve(d.dnsGram, true)
	}
	h.armTun(ctx, sb, d, v, c)
	return nil
}

func (h *Host) publishReserved[V any](slots map[string]*V, id string, v *V) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	held, reserved := slots[id]
	if !reserved || held != nil {
		return false
	}
	slots[id] = v
	return true
}

func (h *Host) dropReservation[V any](slots map[string]*V, id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if v, reserved := slots[id]; reserved && v == nil {
		delete(slots, id)
	}
}

func (h *Host) markLane(ctx context.Context, key types.PoolKey, sock string) error {
	lane := h.Lane(key)
	if lane == "" {
		return nil
	}
	if err := h.o.Engine.MarkLane(ctx, sock, lane); err != nil {
		return fmt.Errorf("mark lane: %w", err)
	}
	return nil
}

func (h *Host) lockNIC(ctx context.Context, sb *types.Sandbox) error {
	if !h.LocksNIC(sb.Key) {
		return nil
	}
	tap := sb.TAP
	if tap == "" {
		var err error
		if tap, err = h.tapOf(ctx, sb.VMName); err != nil {
			return err
		}
	}
	if err := h.o.Lock(tap); err != nil {
		return fmt.Errorf("nft lock %s: %w", tap, err)
	}
	h.KeepLock(sb.ID, tap)
	return nil
}

func (h *Host) tapOf(ctx context.Context, vmName string) (string, error) {
	vm, ok, err := h.o.Engine.Inspect(ctx, vmName)
	if err != nil {
		return "", fmt.Errorf("inspect %s: %w", vmName, err)
	}
	if !ok {
		return "", fmt.Errorf("vm %s not found", vmName)
	}
	if tap := vm.TapDevice(); tap != "" {
		return tap, nil
	}
	return "", fmt.Errorf("no tap for %s", vmName)
}

// LoadCA reads cfg's egress root and this node's intermediate, nil when no pool intercepts.
func LoadCA(cfg *config.Config) (*egress.CA, error) {
	if !slices.ContainsFunc(cfg.Pools, func(s config.PoolSpec) bool { return s.Egress.Intercepts() }) {
		return nil, nil
	}
	ca := cfg.EgressCA
	root, err := os.ReadFile(ca.RootCert)
	if err != nil {
		return nil, fmt.Errorf("read root cert: %w", err)
	}
	interCert, err := os.ReadFile(ca.IntermediateCert)
	if err != nil {
		return nil, fmt.Errorf("read intermediate cert: %w", err)
	}
	interKey, err := os.ReadFile(ca.IntermediateKey)
	if err != nil {
		return nil, fmt.Errorf("read intermediate key: %w", err)
	}
	return egress.LoadCA(root, interCert, interKey)
}
