package e2e

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/engine"
	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sdk/go/silkd/silkdtest"
)

type fakeEngine struct {
	real *engine.Engine
	dir  string

	mu        sync.Mutex
	listeners map[string]io.Closer
	socks     map[string]string
	volumeOps []string
	volumeVMs map[string]bool
	guestEnvs map[string]string
	seq       int

	readerRoot     string
	readerStarts   []string
	readerAttaches []string
}

func newFakeEngine(dir string) *fakeEngine {
	return &fakeEngine{
		real:      engine.New("cocoon", nil, nil, false, false, ""),
		dir:       dir,
		listeners: map[string]io.Closer{},
		socks:     map[string]string{},
		volumeVMs: map[string]bool{},
		guestEnvs: map[string]string{},
	}
}

func (f *fakeEngine) CheckLiveVolumeSupport(context.Context) error { return nil }

func (f *fakeEngine) Clone(_ context.Context, _, name string, _ types.PoolKey, _ int) (types.VMRecord, error) {
	return f.createRecord(name)
}

func (f *fakeEngine) CloneSnap(_ context.Context, _, name string, _ types.PoolKey, _ int) (types.VMRecord, error) {
	return f.createRecord(name)
}

func (f *fakeEngine) RunCold(_ context.Context, name string, _ types.PoolKey, _ string, _ bool, _ int) (types.VMRecord, error) {
	return f.createRecord(name)
}

func (f *fakeEngine) Remove(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if l := f.listeners[name]; l != nil {
		_ = l.Close()
	}
	delete(f.listeners, name)
	delete(f.socks, name)
	if f.volumeVMs[name] {
		delete(f.volumeVMs, name)
		f.volumeOps = append(f.volumeOps, "remove")
	}
	return nil
}

func (f *fakeEngine) Start(_ context.Context, name string) error {
	return fmt.Errorf("fakeEngine cannot cold-boot %s", name)
}

func (f *fakeEngine) CheckResizeSupport(context.Context) error {
	return errors.New("the e2e engine does not resize")
}

func (f *fakeEngine) Resize(_ context.Context, name string, _ types.SizeSpec, _ string) error {
	return fmt.Errorf("fakeEngine cannot resize %s", name)
}

func (f *fakeEngine) CheckCPUWeightSupport(context.Context) error {
	return errors.New("the e2e engine sets no cpu weight")
}

func (f *fakeEngine) SetCPUWeight(_ context.Context, name string, _ int) error {
	return fmt.Errorf("fakeEngine cannot set the cpu weight of %s", name)
}

func (f *fakeEngine) Stop(ctx context.Context, name string) error {
	return f.Remove(ctx, name)
}

func (f *fakeEngine) ReconcileStaleCreate(context.Context, string) (engine.StaleCreateOutcome, error) {
	return engine.StaleCreateNotCreating, nil
}

func (f *fakeEngine) SnapshotSave(_ context.Context, _, _ string) error { return nil }

func (f *fakeEngine) SnapshotExport(_ context.Context, _, toDir string) error {
	return os.MkdirAll(toDir, 0o750)
}

func (f *fakeEngine) DiskAttachSnapshot(_ context.Context, vmName, snapName string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readerAttaches = append(f.readerAttaches, vmName+":"+snapName)
	return "snap-" + snapName, nil
}

func (f *fakeEngine) DiskAttachDir(context.Context, string, string) (string, error) {
	return "", errors.New("no archive in this fake")
}

func (f *fakeEngine) StartReader(_ context.Context, vsockSocket, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readerStarts = append(f.readerStarts, vsockSocket)
	return nil
}

func (f *fakeEngine) DialReader(_ context.Context, _ string) (net.Conn, error) {
	f.mu.Lock()
	root := f.readerRoot
	f.mu.Unlock()
	client, server := net.Pipe()
	go silkdtest.NewFake(root).ServeConn(server)
	return client, nil
}

func (f *fakeEngine) SnapshotRemove(_ context.Context, _ string) error { return nil }

func (f *fakeEngine) SnapshotList(_ context.Context) ([]string, error) { return nil, nil }

func (f *fakeEngine) ImageIDs(context.Context) (map[string]string, error) {
	return map[string]string{testKey.Template: "sha256:rt"}, nil
}

func (f *fakeEngine) WriteInstanceMetadata(context.Context, string, []byte) error { return nil }

func (f *fakeEngine) TunUp(context.Context, string) error { return nil }

func (f *fakeEngine) TunDown(context.Context, string) error { return nil }

func (f *fakeEngine) WriteGuestEnv(_ context.Context, vsockSocket string, doc []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.guestEnvs[vsockSocket] = string(doc)
	return nil
}

func (f *fakeEngine) CheckMigrateSupport(context.Context) error {
	return errors.New("the e2e engine does not migrate")
}

func (f *fakeEngine) CheckBalloonSupport(context.Context) error {
	return errors.New("the e2e engine has no balloon")
}

func (f *fakeEngine) Balloon(context.Context, string, string) (types.VMBalloon, error) {
	return types.VMBalloon{}, errors.New("the e2e engine has no balloon")
}

func (f *fakeEngine) MigrateCapture(context.Context, string, string, bool) (types.MigrateRound, error) {
	return types.MigrateRound{}, errors.New("the e2e engine does not migrate")
}

func (f *fakeEngine) MigrateReceive(context.Context, string, string, types.PoolKey, int) (types.VMRecord, error) {
	return types.VMRecord{}, errors.New("the e2e engine does not migrate")
}

func (f *fakeEngine) MigrateAbort(context.Context, string, string) error { return nil }

func (f *fakeEngine) Hibernate(ctx context.Context, name, _ string) error {
	return f.Remove(ctx, name)
}

func (f *fakeEngine) Restore(_ context.Context, name, _ string) (string, error) {
	return f.create(name)
}

func (f *fakeEngine) List(_ context.Context) ([]types.VMRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var vms []types.VMRecord
	for name, sock := range f.socks {
		vms = append(vms, types.VMRecord{State: "running", VsockSocket: sock, Config: types.VMConfig{Name: name}})
	}
	return vms, nil
}

func (f *fakeEngine) Inspect(ctx context.Context, name string) (types.VMRecord, bool, error) {
	vms, _ := f.List(ctx)
	i := slices.IndexFunc(vms, func(vm types.VMRecord) bool { return vm.Config.Name == name })
	if i < 0 {
		return types.VMRecord{}, false, nil
	}
	return vms[i], true, nil
}

func (f *fakeEngine) VMEvents(ctx context.Context, _ string, _ engine.VMSyncFunc, _ engine.VMChangeFunc) error {
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeEngine) WaitCapture(context.Context, string) error { return nil }

func (f *fakeEngine) Probe(ctx context.Context, vsockSocket string, timeout time.Duration) error {
	return f.real.Probe(ctx, vsockSocket, timeout)
}

func (f *fakeEngine) Resume(context.Context, string) error { return nil }

func (f *fakeEngine) DialGuestPort(context.Context, string, uint16) (net.Conn, error) {
	return nil, errors.New("fakeEngine has no guest port")
}

func (f *fakeEngine) InstallCACert(context.Context, string, []byte, bool) error { return nil }

func (f *fakeEngine) MarkLane(context.Context, string, types.NetRoute) error { return nil }

func (f *fakeEngine) Warmup(context.Context, string, []string, bool) error { return nil }

func (f *fakeEngine) SettleGuest(context.Context, string, bool) error { return nil }

func (f *fakeEngine) WaitDHCP(context.Context, string) error { return nil }

func (f *fakeEngine) TrimCow(context.Context, string) error { return nil }

func (f *fakeEngine) DiskAttach(_ context.Context, vmName string, spec engine.VolumeSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volumeVMs[vmName] = true
	f.volumeOps = append(f.volumeOps, "attach:"+spec.Name+":"+volumeMode(spec.RW))
	return nil
}

func (f *fakeEngine) MountVolume(_ context.Context, _, name, mount string, rw, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volumeOps = append(f.volumeOps, "mount:"+name+":"+mount+":"+volumeMode(rw))
	return nil
}

func (f *fakeEngine) UnmountVolume(_ context.Context, _, mount string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volumeOps = append(f.volumeOps, "umount:"+mount)
	return mount != "", nil
}

func (f *fakeEngine) SyncGuest(_ context.Context, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volumeOps = append(f.volumeOps, "sync")
	return nil
}

func (f *fakeEngine) DetachVolume(ctx context.Context, _, sock, name, mount string) (bool, error) {
	clean, err := f.UnmountVolume(ctx, sock, mount)
	if err != nil {
		return false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volumeOps = append(f.volumeOps, "detach:"+name)
	return clean, nil
}

func (f *fakeEngine) volumeOpsLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.volumeOps)
}

func (f *fakeEngine) guestEnv(sock string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.guestEnvs[sock]
}

func (f *fakeEngine) setReaderRoot(root string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.readerRoot = root
}

func (f *fakeEngine) readerCounts() (started, attached int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.readerStarts), len(f.readerAttaches)
}

func (f *fakeEngine) create(name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	sock := filepath.Join(f.dir, fmt.Sprintf("v%d.sock", f.seq))
	l, err := silkdtest.ListenHybrid(sock, 2048)
	if err != nil {
		return "", err
	}
	f.listeners[name] = l
	f.socks[name] = sock
	return sock, nil
}

func (f *fakeEngine) createRecord(name string) (types.VMRecord, error) {
	sock, err := f.create(name)
	if err != nil {
		return types.VMRecord{}, err
	}
	return types.VMRecord{VsockSocket: sock, Config: types.VMConfig{Name: name, ImageDigest: "sha256:rt"}}, nil
}

func volumeMode(rw bool) string {
	if rw {
		return types.VolumeModeRW
	}
	return types.VolumeModeRO
}
