package egress

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/textproto"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/time/rate"
)

const (
	idleConnTimeout = 90 * time.Second
	// maxIdleConns bounds the upstream pool per sandbox; a guest walking many hosts cannot park a descriptor per host.
	maxIdleConns           = 64
	maxHeaderBytes         = 64 << 10
	maxResponseHeaderBytes = 256 << 10
	maxInjectBody          = 64 << 10
	scrubChunk             = 16 << 10
	maxHostLen             = 253

	refusalRate  = 10
	refusalBurst = 100
)

var (
	// ErrRateLimited refuses a new upstream connection over the claim's connection rate.
	ErrRateLimited  = errors.New("egress: connection rate limit")
	ErrInternalAddr = errors.New("egress: blocked internal address")

	// hopHeaders are hop-by-hop and proxy-scoped headers this hop owns, never passed on.
	hopHeaders = []string{
		"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Proxy-Connection", "TE", "Trailer", "Transfer-Encoding", "Upgrade",
	}

	copyBufs = sync.Pool{New: func() any { b := make([]byte, 2*scrubChunk); return &b }}
)

// TransferFunc receives the payload bytes an allowed tunnel or request moved since its last report.
type TransferFunc func(ev Event, sent, received int64)

// AuditFunc receives every egress decision the proxy takes.
type AuditFunc func(Event)

// Credential is a claim-supplied value the proxy sets on an intercepted request where the guest sent its Placeholder.
type Credential struct {
	Name        string
	Header      string
	Query       string
	Body        bool
	Value       string
	Placeholder string
}

// Secrets resolves a rule's Secret name to the header it injects, and a host to the claim's own credentials for it.
type Secrets interface {
	Header(name string) (header, value string, ok bool)
	Credentials(host string) []Credential
}

// Holder is held for the life of every request and tunnel the proxy serves.
type Holder interface {
	Hold()
	Unhold()
}

// Event is one audited egress attempt; Injected lists the credentials set, comma-separated, and Upstream the proxy host, never their secrets.
type Event struct {
	Method   string
	Host     string
	Port     uint16
	Decision Decision
	Injected string
	Upstream string
	// Local and Remote are the upstream connection's node-side and destination ends.
	Local, Remote netip.AddrPort
}

func (ev *Event) attach(conn net.Conn, err error) {
	switch {
	case errors.Is(err, ErrRateLimited):
		ev.Decision = DecisionRateLimited
	case errors.Is(err, ErrInternalAddr):
		ev.Decision = DecisionDeny
	}
	if ue, ok := errors.AsType[*upstreamError](err); ok {
		ev.Upstream = ue.host
	}
	if conn == nil {
		return
	}
	if tlsConn, ok := conn.(*tls.Conn); ok {
		conn = tlsConn.NetConn()
	}
	ev.Local, ev.Remote = tcpAddrPort(conn.LocalAddr()), tcpAddrPort(conn.RemoteAddr())
	if uc, ok := conn.(*upstreamConn); ok {
		ev.Upstream, ev.Remote = uc.host, uc.target
	}
}

type routeKey struct {
	route string
	mitm  bool
}

type connPools struct {
	tr   *http.Transport
	mitm *http.Transport

	// routed pools each upstream's connections apart, so a route change never reuses another path's conn.
	mu     sync.Mutex
	routed map[routeKey]*http.Transport
}

// Proxy is one sandbox's forward proxy, gated by Policy and audited per request.
type Proxy struct {
	policy   Evaluator
	secrets  Secrets
	ca       *CA
	audit    AuditFunc
	transfer TransferFunc
	ends     bool
	noSplice bool
	router   Router
	holder   Holder
	pools    atomic.Pointer[connPools]
	refusals *rate.Limiter
	limits   atomic.Pointer[limiters]
	bigBufs  atomic.Int32
	every    time.Duration
	stop     chan struct{}

	leafMu sync.Mutex
	leaves map[string]*tls.Certificate
	// tickets lets a guest resume an intercepted TLS session on its next CONNECT.
	tickets [][32]byte

	// conns tracks both halves of every tunnel and SOCKS5 connection, which http.Server.Close does not reach.
	connMu    sync.Mutex
	conns     map[net.Conn]struct{}
	transfers map[*transfer]struct{}
	closed    bool
	scope     context.Context
	endScope  context.CancelFunc
}

// New builds a Proxy for one sandbox; secrets, ca, audit and holder may be nil, router must not.
func New(policy Evaluator, secrets Secrets, ca *CA, router Router, audit AuditFunc, holder Holder) *Proxy {
	direct := func(ctx context.Context, network, addr string) (net.Conn, error) {
		return router.Dial(ctx, "", network, addr)
	}
	p := &Proxy{
		policy:    policy,
		secrets:   secrets,
		ca:        ca,
		audit:     audit,
		router:    router,
		holder:    holder,
		refusals:  rate.NewLimiter(refusalRate, refusalBurst),
		stop:      make(chan struct{}),
		conns:     map[net.Conn]struct{}{},
		transfers: map[*transfer]struct{}{},
	}
	p.scope, p.endScope = context.WithCancel(context.Background())
	// The stdlib default of 2 idle conns per host re-dials bursty same-host traffic.
	pools := &connPools{tr: &http.Transport{DialContext: direct, MaxIdleConns: maxIdleConns, MaxIdleConnsPerHost: 8, IdleConnTimeout: idleConnTimeout, TLSHandshakeTimeout: interceptTimeout, MaxResponseHeaderBytes: maxResponseHeaderBytes, DisableCompression: true}, routed: map[routeKey]*http.Transport{}}
	if ca != nil {
		pools.mitm = pools.tr.Clone()
		pools.mitm.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		p.leaves = map[string]*tls.Certificate{}
		p.tickets = make([][32]byte, 1)
		_, _ = rand.Read(p.tickets[0][:])
	}
	p.pools.Store(pools)
	return p
}

// OnTransfer reports every allowed tunnel's and request's payload bytes to f; call it before serving.
func (p *Proxy) OnTransfer(f TransferFunc) { p.transfer = f }

// RecordEnds puts every forwarded request's upstream connection ends on its Event; call it before serving.
func (p *Proxy) RecordEnds() { p.ends = true }

func (p *Proxy) Server() *http.Server {
	return &http.Server{Handler: p, ReadHeaderTimeout: interceptTimeout, IdleTimeout: idleConnTimeout, MaxHeaderBytes: maxHeaderBytes}
}

// NoRxSplice copies upstream bytes to the guest in user space; call it before serving.
func (p *Proxy) NoRxSplice() { p.noSplice = true }

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer p.hold()()
	if r.Method == http.MethodConnect {
		p.serveConnect(w, r)
		return
	}
	p.serveForward(w, r)
}

// Close ends every hijacked tunnel, which outlives http.Server.Close; idempotent.
func (p *Proxy) Close() {
	p.connMu.Lock()
	if !p.closed {
		close(p.stop)
	}
	p.closed = true
	p.connMu.Unlock()
	if l := p.limits.Swap(nil); l != nil {
		l.cancel()
	}
	p.DropTunnels()
}

func (p *Proxy) DropTunnels() {
	p.connMu.Lock()
	conns := slices.Collect(maps.Keys(p.conns))
	clear(p.conns)
	p.endScope()
	p.scope, p.endScope = context.WithCancel(context.Background())
	p.connMu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
	p.ResetPools()
}

// ResetPools moves new requests to fresh pools; the old ones close each connection as its in-flight request ends.
func (p *Proxy) ResetPools() {
	cur := p.pools.Load()
	next := &connPools{tr: cur.tr.Clone(), routed: map[routeKey]*http.Transport{}}
	if cur.mitm != nil {
		next.mitm = cur.mitm.Clone()
	}
	old := p.pools.Swap(next)
	old.mu.Lock()
	idle := append(slices.Collect(maps.Values(old.routed)), old.tr)
	old.mu.Unlock()
	if old.mitm != nil {
		idle = append(idle, old.mitm)
	}
	for _, tr := range idle {
		tr.CloseIdleConnections()
	}
}

// track registers conn for Close; false means closed or dropped since scope was taken, conn closed instead.
func (p *Proxy) track(scope context.Context, conn net.Conn) bool {
	p.connMu.Lock()
	defer p.connMu.Unlock()
	if p.closed || scope.Err() != nil {
		_ = conn.Close()
		return false
	}
	p.conns[conn] = struct{}{}
	return true
}

func (p *Proxy) dropScope() context.Context {
	p.connMu.Lock()
	defer p.connMu.Unlock()
	return p.scope
}

func (p *Proxy) untrack(conn net.Conn) {
	p.connMu.Lock()
	delete(p.conns, conn)
	p.connMu.Unlock()
}

func (p *Proxy) hold() func() {
	if p.holder == nil {
		return func() {}
	}
	p.holder.Hold()
	return p.holder.Unhold
}

func (p *Proxy) serveConnect(w http.ResponseWriter, r *http.Request) {
	scope := p.dropScope()
	host, port, ok := hostPort(r.Host, 443)
	if !ok {
		p.record(Event{Method: r.Method, Host: host, Decision: DecisionDeny})
		denied(w, host)
		return
	}
	decision, intercept := p.tunnelDecision(host, port, true)
	ev := Event{Method: r.Method, Host: host, Port: port, Decision: decision}
	if intercept {
		p.record(ev)
		p.serveIntercept(scope, w, r, host, port)
		return
	}
	if decision == DecisionDeny {
		p.record(ev)
		denied(w, host)
		return
	}
	upstream, err := p.router.Dial(r.Context(), p.router.Route(), "tcp", net.JoinHostPort(host, strconv.Itoa(int(port))))
	ev.attach(upstream, err)
	p.record(ev)
	if err != nil {
		upstreamFailed(w, err)
		return
	}
	defer func() { _ = upstream.Close() }()
	if !p.track(scope, upstream) {
		denied(w, host)
		return
	}
	defer p.untrack(upstream)
	client, brw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "egress: connection cannot be hijacked", http.StatusInternalServerError)
		return
	}
	defer func() { _ = client.Close() }()
	if !p.track(scope, client) {
		return
	}
	defer p.untrack(client)
	if _, err = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	t := p.begin(ev, client, upstream)
	p.charge(false, brw.Reader.Buffered())
	early, err := flushBuffered(brw.Reader, upstream)
	t.sent.Add(early)
	if err == nil {
		p.splice(t)
	}
	p.finish(t, true)
}

// tunnelDecision treats an inject rule as a plain one when injects is false.
func (p *Proxy) tunnelDecision(host string, port uint16, injects bool) (decision Decision, intercept bool) {
	// Host-gate interception: the tunnel's CONNECT verb is not the request method.
	if p.ca != nil {
		if rule, d := p.policy.EvalHost(host, port); d == DecisionAllow &&
			(rule.Intercept == InterceptAlways || rule.Intercept == InterceptInject && injects && p.holdsCredential(host)) {
			return DecisionAllow, true
		}
	}
	_, decision = p.policy.Eval(host, http.MethodConnect, port)
	return decision, false
}

func (p *Proxy) holdsCredential(host string) bool {
	return p.secrets != nil && slices.ContainsFunc(p.secrets.Credentials(strings.ToLower(host)), func(c Credential) bool { return c.Value != "" })
}

func (p *Proxy) serveForward(w http.ResponseWriter, r *http.Request) {
	scope := p.dropScope()
	if !r.URL.IsAbs() {
		http.Error(w, "egress: proxy requires an absolute-form request URI", http.StatusBadRequest)
		return
	}
	def := uint16(80)
	if r.URL.Scheme == "https" {
		def = 443
	}
	host, port, ok := hostPort(r.URL.Host, def)
	if !ok {
		p.record(Event{Method: r.Method, Host: host, Decision: DecisionDeny})
		denied(w, host)
		return
	}
	rule, decision := p.policy.Eval(host, r.Method, port)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(scope, cancel)()
	p.relay(w, r.WithContext(ctx), Event{Method: r.Method, Host: host, Port: port, Decision: decision}, rule, false, nil)
}

func (p *Proxy) relay(w http.ResponseWriter, r *http.Request, ev Event, rule Rule, mitm bool, prepare func(*http.Request)) {
	if ev.Decision == DecisionDeny {
		p.record(ev)
		denied(w, ev.Host)
		return
	}

	route := p.router.Route()
	ctx := r.Context()
	var t *transfer
	var got *net.Conn
	if p.ends || route != "" {
		got = new(net.Conn)
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				*got = info.Conn
				settled := ev
				settled.attach(info.Conn, nil)
				p.settle(t, settled)
			},
		})
	}
	out := r.Clone(ctx)
	if prepare != nil {
		prepare(out)
	}
	out.RequestURI = ""
	out.Close = false // the guest's Connection: close is its own; the upstream pool keeps the conn
	stripHop(out.Header)
	var sc *scrubber
	ev.Injected, sc = p.inject(rule, out, ev.Host, mitm)
	if sc != nil {
		// The scrub needs the whole body uncompressed.
		out.Header.Set("Accept-Encoding", "identity")
		for _, h := range []string{"Range", "If-Range"} {
			out.Header.Del(h)
		}
	}
	t = p.begin(ev)
	if out.Body != nil && out.Body != http.NoBody {
		t.body = meteredBody{r: out.Body, p: p, n: &t.sent, Closer: out.Body}
		t.body.eof.Store(out.Body != r.Body)
		out.Body = &t.body
	}
	var failed bool
	defer func() { p.finish(t, !failed || t.sent.Load() > 0) }()

	_ = http.NewResponseController(w).EnableFullDuplex()
	resp, err := p.transport(route, mitm).RoundTrip(out)
	var conn net.Conn
	if got != nil {
		conn = *got
	}
	ev.attach(conn, err)
	p.record(ev)
	p.settle(t, ev)
	if err != nil {
		failed = true
		t.closeIfUploading(w.Header())
		upstreamFailed(w, err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if sc != nil {
		if coding := strings.Join(resp.Header.Values("Content-Encoding"), ","); coding != "" && !strings.EqualFold(coding, "identity") {
			t.closeIfUploading(w.Header())
			http.Error(w, "egress: the origin sent a coded body on a request that carries a credential", http.StatusBadGateway)
			return
		}
	}
	maps.Copy(w.Header(), resp.Header)
	stripHop(w.Header())
	var src io.Reader = resp.Body
	if sc != nil {
		sc.header(w.Header())
		w.Header().Del("Content-Length")
		buf := copyBufs.Get().(*[]byte)
		defer copyBufs.Put(buf)
		src = newScrubReader(resp.Body, sc, *buf)
	}
	t.closeIfUploading(w.Header())
	t.resp = meter{r: src, p: p, rx: true, n: &t.received}
	src = &t.resp
	w.WriteHeader(resp.StatusCode)
	var copyErr error
	if streamed(resp) {
		copyErr = copyFlushing(w, src)
	} else {
		_, copyErr = io.Copy(w, src)
	}
	if copyErr != nil {
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
}

func (p *Proxy) transport(route string, mitm bool) *http.Transport {
	pools := p.pools.Load()
	base := pools.tr
	if mitm {
		base = pools.mitm
	}
	if route == "" {
		return base
	}
	pools.mu.Lock()
	defer pools.mu.Unlock()
	key := routeKey{route: route, mitm: mitm}
	tr := pools.routed[key]
	if tr == nil {
		tr = base.Clone()
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return p.router.Dial(ctx, route, network, addr)
		}
		pools.routed[key] = tr
	}
	return tr
}

func (p *Proxy) reportTransfer(ev Event, sent, received int64) {
	if p.transfer != nil {
		p.transfer(ev, sent, received)
	}
}

func (p *Proxy) record(ev Event) {
	if p.audit == nil || ev.Decision != DecisionAllow && !p.refusals.Allow() {
		return
	}
	ev.Host, ev.Method = ev.Host[:min(len(ev.Host), maxHostLen)], ev.Method[:min(len(ev.Method), maxHostLen)]
	p.audit(ev)
}

// inject sets the rule's secret, then on an intercepted request the claim credentials the guest asked for, and returns a scrubber for the query credentials it filled.
func (p *Proxy) inject(rule Rule, out *http.Request, host string, mitm bool) (string, *scrubber) {
	if p.secrets == nil {
		return "", nil
	}
	var names, set []string
	if rule.Secret != "" {
		if header, value, ok := p.secrets.Header(rule.Secret); ok && value != "" {
			out.Header.Set(header, value)
			names, set = append(names, rule.Secret), append(set, header)
		}
	}
	if !mitm {
		return strings.Join(names, ","), nil
	}
	var filled, bodyCreds []Credential
	for _, c := range p.secrets.Credentials(strings.ToLower(host)) {
		if c.Value == "" {
			continue
		}
		if c.Query != "" {
			if q := replaceParam(out.URL.RawQuery, c.Query, c.Placeholder, c.Value); q != out.URL.RawQuery {
				out.URL.RawQuery, filled = q, append(filled, c)
			} else if c.Body {
				bodyCreds = append(bodyCreds, c)
			}
			continue
		}
		if (c.Placeholder != "" && out.Header.Get(c.Header) != c.Placeholder) ||
			slices.ContainsFunc(set, func(s string) bool { return strings.EqualFold(s, c.Header) }) {
			continue
		}
		out.Header.Set(c.Header, c.Value)
		names, set = append(names, "claim:"+c.Name), append(set, c.Header)
	}
	filled = append(filled, substituteBody(out, bodyCreds)...)
	for _, c := range filled {
		names = append(names, "claim:"+c.Name)
	}
	return strings.Join(names, ","), newScrubber(filled)
}

type echoForm struct {
	old         string
	raw         []byte
	placeholder string
}

// scrubber turns each filled query credential's value, in the escapings a reflected URL carries, back into its placeholder.
type scrubber struct {
	echoes  []echoForm
	first   [256]bool
	longest int
}

func newScrubber(filled []Credential) *scrubber {
	if len(filled) == 0 {
		return nil
	}
	sc := &scrubber{}
	for _, c := range filled {
		values, placeholders := escapings(c.Value), escapings(c.Placeholder)
		for i, old := range values {
			if !slices.ContainsFunc(sc.echoes, func(e echoForm) bool { return e.old == old }) {
				sc.echoes = append(sc.echoes, echoForm{old: old, raw: []byte(old), placeholder: placeholders[i]})
				sc.first[old[0]], sc.longest = true, max(sc.longest, len(old))
			}
		}
	}
	slices.SortStableFunc(sc.echoes, func(a, b echoForm) int { return cmp.Compare(len(b.old), len(a.old)) })
	return sc
}

func (sc *scrubber) header(h http.Header) {
	for _, vs := range h {
		for i, v := range vs {
			for _, e := range sc.echoes {
				v = strings.ReplaceAll(v, e.old, e.placeholder)
			}
			vs[i] = v
		}
	}
}

// scrubReader streams a response body through a scrubber, holding back only a tail that may begin a match.
type scrubReader struct {
	src     io.Reader
	sc      *scrubber
	pending []byte
	out     bytes.Buffer
	err     error
}

// newScrubReader splits buf, at least two chunks long, between the bytes read and the bytes scrubbed.
func newScrubReader(src io.Reader, sc *scrubber, buf []byte) *scrubReader {
	return &scrubReader{src: src, sc: sc, pending: buf[:0:scrubChunk], out: *bytes.NewBuffer(buf[scrubChunk:scrubChunk])}
}

func (s *scrubReader) Read(b []byte) (int, error) {
	for s.out.Len() == 0 && s.err == nil {
		if len(s.pending) == cap(s.pending) {
			s.pending = slices.Grow(s.pending, scrubChunk)
		}
		n, err := s.src.Read(s.pending[len(s.pending):cap(s.pending)])
		s.pending, s.err = s.pending[:len(s.pending)+n], err
		s.scan()
	}
	if s.out.Len() == 0 {
		return 0, s.err
	}
	return s.out.Read(b)
}

func (s *scrubReader) scan() {
	buf, i := s.pending, 0
	for {
		at, k := -1, 0
		for j, e := range s.sc.echoes {
			if idx := bytes.Index(buf[i:], e.raw); idx >= 0 && (at < 0 || idx < at) {
				at, k = idx, j
			}
		}
		if at < 0 {
			break
		}
		at += i
		if s.err == nil && at > len(buf)-s.sc.longest && len(buf)-s.partial(buf[i:]) <= at {
			break
		}
		s.out.Write(buf[i:at])
		s.out.WriteString(s.sc.echoes[k].placeholder)
		i = at + len(s.sc.echoes[k].raw)
	}
	hold := 0
	if s.err == nil {
		hold = s.partial(buf[i:])
	}
	s.out.Write(buf[i : len(buf)-hold])
	s.pending = s.pending[:copy(s.pending, buf[len(buf)-hold:])]
}

func (s *scrubReader) partial(tail []byte) int {
	for k := min(len(tail), s.sc.longest-1); k > 0; k-- {
		if s.sc.first[tail[len(tail)-k]] && slices.ContainsFunc(s.sc.echoes, func(e echoForm) bool {
			return len(e.raw) > k && bytes.HasPrefix(e.raw, tail[len(tail)-k:])
		}) {
			return k
		}
	}
	return 0
}

func stripHop(h http.Header) {
	// Connection may name additional hop headers this hop must consume.
	for _, v := range h.Values("Connection") {
		for f := range strings.SplitSeq(v, ",") {
			if f = textproto.TrimString(f); f != "" {
				h.Del(f)
			}
		}
	}
	for _, k := range hopHeaders {
		h.Del(k)
	}
}

func flushBuffered(r *bufio.Reader, w io.Writer) (int64, error) {
	if r.Buffered() == 0 {
		return 0, nil
	}
	b, _ := r.Peek(r.Buffered())
	n, err := w.Write(b)
	return int64(n), err
}

func spliceable(c net.Conn) net.Conn {
	if d, ok := c.(interface{ NetConn() net.Conn }); ok {
		if u, ok := d.NetConn().(*net.UnixConn); ok {
			return u
		}
	}
	return c
}

func streamed(resp *http.Response) bool {
	return resp.ContentLength < 0 || mediaType(resp.Header) == "text/event-stream"
}

func mediaType(h http.Header) string {
	mt, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	return strings.ToLower(strings.TrimSpace(mt))
}

func copyFlushing(w http.ResponseWriter, body io.Reader) error {
	rc := http.NewResponseController(w)
	if rc.Flush() != nil {
		_, err := io.Copy(w, body)
		return err
	}
	buf := copyBufs.Get().(*[]byte)
	defer copyBufs.Put(buf)
	for {
		n, err := body.Read(*buf)
		if n > 0 {
			if _, werr := w.Write((*buf)[:n]); werr != nil {
				return werr
			}
			if werr := rc.Flush(); werr != nil {
				return werr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func upstreamFailed(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrRateLimited) {
		http.Error(w, err.Error(), http.StatusTooManyRequests)
		return
	}
	http.Error(w, "egress: upstream unreachable", http.StatusBadGateway)
}

func denied(w http.ResponseWriter, host string) {
	http.Error(w, fmt.Sprintf("egress denied: %s", host), http.StatusForbidden)
}

// hostPort splits an authority; a bare host takes def, a port outside 1-65535, a host past 253 bytes, a zone or non-ASCII byte, or a malformed authority is refused rather than defaulted.
func hostPort(authority string, def uint16) (host string, port uint16, ok bool) {
	host, text, err := net.SplitHostPort(authority)
	if err != nil {
		literal, bracketed := strings.CutPrefix(authority, "[")
		if !bracketed {
			return authority, def, plainHost(authority) && !strings.ContainsAny(authority, ":[]")
		}
		literal, closed := strings.CutSuffix(literal, "]")
		addr, parseErr := netip.ParseAddr(literal)
		return literal, def, closed && parseErr == nil && addr.Is6() && plainHost(literal)
	}
	n, err := strconv.ParseUint(text, 10, 16)
	return host, uint16(n), err == nil && n != 0 && plainHost(host)
}

func plainHost(host string) bool {
	return host != "" && len(host) <= maxHostLen && !strings.ContainsFunc(host, func(r rune) bool { return r == '%' || r >= utf8.RuneSelf })
}

func tcpAddrPort(a net.Addr) netip.AddrPort {
	ta, _ := a.(*net.TCPAddr)
	ap := ta.AddrPort()
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// replaceParam fills the first name=placeholder pair of a query or form string, leaving every other byte as sent.
func replaceParam(raw, name, placeholder, value string) string {
	for rest, at := raw, 0; rest != ""; {
		pair, next, _ := strings.Cut(rest, "&")
		k, v, _ := strings.Cut(pair, "=")
		if uk, err := url.QueryUnescape(k); err == nil && uk == name {
			if uv, err := url.QueryUnescape(v); err == nil && uv == placeholder {
				return raw[:at] + k + "=" + url.QueryEscape(value) + raw[at+len(pair):]
			}
		}
		at, rest = at+len(pair)+1, next
	}
	return raw
}

// replaceMember fills the first top-level string member name holding placeholder, leaving every other byte as sent.
func replaceMember(doc, name, placeholder, value string) string {
	if !strings.Contains(doc, `\`) && (!strings.Contains(doc, name) || !strings.Contains(doc, placeholder)) {
		return doc
	}
	dec := jsontext.NewDecoder(strings.NewReader(doc))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return doc
	}
	for dec.PeekKind() == '"' {
		key, err := dec.ReadToken()
		if err != nil {
			return doc
		}
		if key.String() != name || dec.PeekKind() != '"' {
			if dec.SkipValue() != nil {
				return doc
			}
			continue
		}
		raw, err := dec.ReadValue()
		if err != nil {
			return doc
		}
		if v, unquoteErr := jsontext.AppendUnquote(nil, raw); unquoteErr != nil || string(v) != placeholder {
			continue
		}
		quoted, err := jsontext.AppendQuote(nil, value)
		if err != nil {
			return doc
		}
		end := int(dec.InputOffset())
		return doc[:end-len(raw)] + string(quoted) + doc[end:]
	}
	return doc
}

func substituteBody(out *http.Request, creds []Credential) []Credential {
	if len(creds) == 0 || out.ContentLength <= 0 || out.ContentLength > maxInjectBody {
		return nil
	}
	replace := replaceMember
	switch mediaType(out.Header) {
	case "application/x-www-form-urlencoded":
		replace = replaceParam
	case "application/json":
	default:
		return nil
	}
	b := make([]byte, out.ContentLength)
	if _, err := io.ReadFull(out.Body, b); err != nil {
		return nil
	}
	body := string(b)
	var filled []Credential
	for _, c := range creds {
		if next := replace(body, c.Query, c.Placeholder, c.Value); next != body {
			body, filled = next, append(filled, c)
		}
	}
	out.Body, out.ContentLength = io.NopCloser(strings.NewReader(body)), int64(len(body))
	return filled
}

// escapings returns the forms an echo of s takes; newScrubber pairs a value's forms with its placeholder's by index.
func escapings(s string) [4]string {
	return [4]string{s, url.QueryEscape(s), url.PathEscape(s), strings.ReplaceAll(s, "/", `\/`)}
}
