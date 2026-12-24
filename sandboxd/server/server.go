// Package server exposes the /v1 control plane over HTTP/JSON, plus the data plane — an HTTP Upgrade relayed byte-for-byte between the client and the guest's silkd vsock port.
package server

import (
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/projecteru2/core/log"
	"golang.org/x/sync/semaphore"

	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/pool"
	"github.com/cocoonstack/sandbox/sandboxd/store/peer"
	"github.com/cocoonstack/sandbox/sandboxd/tenants"
	"github.com/cocoonstack/sandbox/sandboxd/tunnet"
	"github.com/cocoonstack/sandbox/sandboxd/types"
	"github.com/cocoonstack/sandbox/sandboxd/usage"
)

const (
	upgradeProto = "silkd"
	// upgradeProtoTCP names the guest-port passthrough: raw bytes, no framing of ours.
	upgradeProtoTCP = "tcp"
	maxBodyBytes    = 1 << 20
	maxMetadataDoc  = 4 << 10
	previewTTL      = time.Hour

	defaultPage = 1000
	maxPage     = 10000
)

var poolErrHTTP = []struct {
	err  error
	code int
	msg  string
}{
	{pool.ErrBadKey, http.StatusBadRequest, ""},
	{pool.ErrBadVolume, http.StatusBadRequest, ""},
	{pool.ErrBadName, http.StatusBadRequest, ""},
	{pool.ErrBadCount, http.StatusBadRequest, ""},
	{pool.ErrBadEnv, http.StatusBadRequest, ""},
	{pool.ErrBadTenant, http.StatusBadRequest, ""},
	{pool.ErrBadConfig, http.StatusBadRequest, ""},
	{pool.ErrReloadRefused, http.StatusConflict, ""},
	{pool.ErrTenantRemoved, http.StatusForbidden, ""},
	{pool.ErrTenantStoreDown, http.StatusServiceUnavailable, "tenant store down; retry"},
	{pool.ErrPoolStoreDown, http.StatusServiceUnavailable, "pool set store down; retry"},
	{pool.ErrArchiveStoreDown, http.StatusServiceUnavailable, "archive registry down; retry"},
	{pool.ErrVolumeCatalogUnavailable, http.StatusServiceUnavailable, "volume catalog unavailable; retry"},
	{pool.ErrLeaseLost, http.StatusServiceUnavailable, "lease lost; retry"},
	{pool.ErrEvacuating, http.StatusServiceUnavailable, "sandbox moving to another node; retry"},
	{pool.ErrMoveStoreDown, http.StatusServiceUnavailable, ""},
	{pool.ErrMoveDowntime, http.StatusServiceUnavailable, ""},
	{pool.ErrMoveTarget, http.StatusBadGateway, ""},
	{pool.ErrNotMovable, http.StatusConflict, ""},
	{pool.ErrNoEgress, http.StatusConflict, ""},
	{pool.ErrNoEgressHibernate, http.StatusConflict, ""},
	{pool.ErrNoEgressFork, http.StatusConflict, ""},
	{pool.ErrTunOffPromote, http.StatusConflict, ""},
	{pool.ErrVolumeCapture, http.StatusConflict, ""},
	{pool.ErrVolumeBusy, http.StatusConflict, ""},
	{pool.ErrVolumeRegistrationConflict, http.StatusConflict, pool.ErrVolumeRegistrationConflict.Error()},
	{pool.ErrVolumeNeedsRecovery, http.StatusConflict, ""},
	{pool.ErrArchived, http.StatusConflict, ""},
	{pool.ErrPaused, http.StatusConflict, ""},
	{pool.ErrTunRaced, http.StatusConflict, ""},
	{pool.ErrFailed, http.StatusConflict, ""},
	{pool.ErrNotResizable, http.StatusConflict, ""},
	{pool.ErrReplaced, http.StatusServiceUnavailable, pool.ErrReplaced.Error()},
	{pool.ErrNoInstanceMetadata, http.StatusConflict, ""},
	{pool.ErrBalloonOff, http.StatusConflict, ""},
	{pool.ErrNoBalloon, http.StatusConflict, ""},
	{pool.ErrWindowsUnsupported, http.StatusConflict, ""},
	{pool.ErrBalloonTarget, http.StatusBadRequest, ""},
	{pool.ErrNoCPUWeight, http.StatusConflict, ""},
	{pool.ErrQuota, http.StatusTooManyRequests, ""},
	{pool.ErrHealBusy, http.StatusServiceUnavailable, ""},
	{pool.ErrPooledTemplate, http.StatusConflict, ""},
	{pool.ErrTemplateOwned, http.StatusConflict, ""},
	{pool.ErrTemplateReplaced, http.StatusPreconditionFailed, ""},
	{pool.ErrUnknownSandbox, http.StatusNotFound, "unknown sandbox"},
	{pool.ErrUnknownTemplate, http.StatusNotFound, "unknown template"},
	{pool.ErrUnknownCheckpoint, http.StatusNotFound, "unknown checkpoint"},
	{pool.ErrUnknownTenant, http.StatusNotFound, "unknown tenant"},
}

// Manager is the pool manager slice the server consumes; an empty tenant means root.
type Manager interface {
	ClaimWarm(ctx context.Context, key types.PoolKey, o pool.ClaimOptions) (*types.Sandbox, error)
	ClaimProvision(ctx context.Context, key types.PoolKey, o pool.ClaimOptions) (*types.Sandbox, error)
	NetRoute(sb *types.Sandbox) types.NetRoute
	Release(ctx context.Context, id string, cred pool.Cred) error
	Hibernate(ctx context.Context, id string, cred pool.Cred) error
	Wake(ctx context.Context, id string, cred pool.Cred) error
	Renew(ctx context.Context, id string, cred pool.Cred, ttl time.Duration, onExpire types.ExpireAction) (time.Time, error)
	Fork(ctx context.Context, id string, cred pool.Cred, count int, ttl time.Duration, onExpire types.ExpireAction, claimRefPrefix string) ([]*types.Sandbox, error)
	Promote(ctx context.Context, id string, cred pool.Cred, template, tenant string) (types.PoolKey, string, error)
	DeleteTemplate(ctx context.Context, key types.PoolKey, tenant, digest string) error
	SetTemplateLabels(ctx context.Context, key types.PoolKey, labels types.Metadata, tenant, digest string) error
	Checkpoint(ctx context.Context, id string, cred pool.Cred, name, tenant string) (types.Checkpoint, error)
	Counters() pool.Counters
	TenantClaims() map[string]int
	VolumePlacement(key types.PoolKey, tenant string, names []string) (bool, error)
	Volumes(tenant string, holders map[string]int) []types.VolumeInfo
	RegisterVolume(ctx context.Context, name string, spec types.VolumeRegistration) error
	UnregisterVolume(ctx context.Context, name string) error
	GetVolumes(id, tenant string) (types.SandboxVolumesResponse, error)
	SetVolumes(ctx context.Context, id, tenant string, volumes []types.Volume) (types.SandboxVolumesResponse, error)
	PatchVolumes(ctx context.Context, id, tenant string, patch types.VolumePatch) (types.SandboxVolumesResponse, error)
	Sandboxes(tenant, claimRef string, metadata types.Metadata, after string, limit int) []pool.SandboxSummary
	Sandbox(id string) (pool.SandboxSummary, bool)
	Stats(ctx context.Context, id string) (pool.SandboxStats, bool)
	AllStats(ctx context.Context) ([]pool.SandboxStats, error)
	SetInstanceMetadata(ctx context.Context, id string, doc []byte) error
	SetEnv(ctx context.Context, id string, env types.Env, tenant string) error
	PatchEnv(ctx context.Context, id string, patch types.EnvPatch, tenant string) error
	Env(id, tenant string) (types.Env, error)
	SetTun(ctx context.Context, id string, enabled *bool, profile *string) error
	SetEgressLimit(ctx context.Context, id string, l types.EgressLimit) error
	SetCPUWeight(ctx context.Context, id string, weight int) error
	SetBalloon(ctx context.Context, id, target string) (types.VMBalloon, error)
	Resize(ctx context.Context, id string, size types.Size) error
	TunStats() (tunnet.Stats, bool)
	Audit(ctx context.Context, id string, line []byte)
	AuditEnabled() bool
	AuditTokenRead(ctx context.Context, id string)
	ClaimCheckpoint(ctx context.Context, ckptID string, o pool.ClaimOptions) (*types.Sandbox, error)
	ClaimCheckpointHeal(ctx context.Context, ckptID string, o pool.ClaimOptions) (*types.Sandbox, error)
	Checkpoints(ctx context.Context, tenant string) ([]types.Checkpoint, error)
	HasCheckpoint(ctx context.Context, ckptID string) bool
	FetchCheckpoint(ctx context.Context, ckptID string) (dir string, meta []byte, release func(), err error)
	DeleteCheckpoint(ctx context.Context, ckptID, tenant string, scope pool.DeleteScope) error
	ClaimDeadline(id, token string) (time.Time, error)
	HasGolden(ctx context.Context, key types.PoolKey, tenant string) bool
	HasPoolGolden(key types.PoolKey) bool
	HasPromotedTemplate(ctx context.Context, key types.PoolKey, tenant string) bool
	AgentSocket(id string, cred pool.Cred) (string, error)
	Adopt(ctx context.Context, id string, cred pool.Cred, room bool) (bool, error)
	DialPort(ctx context.Context, id string, cred pool.Cred, port uint16) (net.Conn, error)
	DialPortAwake(ctx context.Context, id string, cred pool.Cred, port uint16) (net.Conn, error)
	WakeAgentSocket(ctx context.Context, id string, cred pool.Cred) (string, <-chan struct{}, func(), error)
	NoteUnreachable(id string)
	WakeAgentSocketOrRead(ctx context.Context, id string, cred pool.Cred) (string, <-chan struct{}, func(), error)
	SleepingSource(id, token string) string
	DialReader(ctx context.Context, id, token string) (conn net.Conn, source string, err error)
	SetPools(ctx context.Context, pools []config.PoolSpec) error
	TenantByToken(ctx context.Context, token string) (*tenants.TenantRecord, error)
	Tenants(ctx context.Context, after string, limit int) (pool.TenantPage, error)
	SetTenants(ctx context.Context, specs []tenants.TenantSpec) error
	PutTenant(ctx context.Context, spec tenants.TenantSpec) error
	DeleteTenant(ctx context.Context, name string) error
	Drain(ctx context.Context)
	Evacuate(ctx context.Context)
	Undrain()
	Cordon(ctx context.Context) error
	Uncordon(ctx context.Context) error
	Info() ([]pool.PoolInfo, pool.Gauges)
	Templates() []pool.TemplateInfo
	Move(ctx context.Context, id, addr string, maxDowntime time.Duration) (pool.MoveResult, error)
	AdmitMove(ctx context.Context, id string, a pool.MoveAdmission) (string, error)
	ReceiveMoveRound(id string, body io.Reader) error
	CommitMove(ctx context.Context, id string, claim []byte, epoch int64) error
	DropMove(id string)
}

// Dialer opens the hybrid-vsock connection to a VM's silkd.
type Dialer interface {
	DialSilkd(ctx context.Context, vsockSocket string) (net.Conn, error)
	KillSilkd(ctx context.Context, vsockSocket string, pid uint32) error
}

// Placer names peers for redirect placement and lists the mesh; nil on a single-node deployment.
type Placer interface {
	ClientAddr(addr string) string
	Candidates(keyHash string) []string
	PoolPeers(keyHash string) []string
	VolumeCandidates(keyHash string, names []string) []string
	TemplateOwners(keyHash string) []string
	VolumeOwners(names []string) []string
	TemplateVolumeOwners(keyHash string, names []string) []string
	VolumeHolders() map[string]int
	PeerAddrs() []string
	ConfigMismatches() int
}

// CheckpointProber answers which peers hold a checkpoint, asked live rather than gossiped.
type CheckpointProber interface {
	Owners(ctx context.Context, id string) []string
	Forget(id string)
}

// UsageReader reads the cell's shared usage table.
type UsageReader interface {
	List(ctx context.Context, q usage.Query) ([]usage.Record, error)
}

// ConfigReloader re-reads the node config and applies its reloadable settings.
type ConfigReloader func(ctx context.Context) (pool.ReloadResult, error)

// InfoResponse is the wire reply of GET /v1/info.
type InfoResponse struct {
	Pools            []pool.PoolInfo     `json:"pools"`
	Templates        []pool.TemplateInfo `json:"templates"`
	Claimed          int                 `json:"claimed"`
	Running          int                 `json:"running"`
	MaxRunning       int                 `json:"max_running,omitzero"`
	Hibernated       int                 `json:"hibernated"`
	Archived         int                 `json:"archived"`
	Failed           int                 `json:"failed,omitzero"`
	Draining         bool                `json:"draining,omitzero"`
	Cordoned         bool                `json:"cordoned,omitzero"`
	Evacuating       int                 `json:"evacuating,omitzero"`
	AdvertiseAddr    string              `json:"advertise_addr,omitempty"`
	Peers            []string            `json:"peers,omitempty"`
	AtCapacity       bool                `json:"at_capacity,omitzero"`
	AtCapacityReason string              `json:"at_capacity_reason,omitempty"`
}

// SandboxListResponse is the wire reply of GET /v1/sandboxes; Next is set when a limited page is full.
type SandboxListResponse struct {
	Sandboxes []pool.SandboxSummary `json:"sandboxes"`
	Next      string                `json:"next,omitempty"`
}

// StatsListResponse is the wire reply of GET /v1/stats.
type StatsListResponse struct {
	Sandboxes []pool.SandboxStats `json:"sandboxes"`
}

// TemplateLabelsRequest is the wire body of PUT /v1/templates/labels; it replaces the template's whole label map.
type TemplateLabelsRequest struct {
	Labels types.Metadata `json:"labels"`
}

// SandboxEnv is the wire body of PUT and the reply of GET /v1/sandboxes/{id}/env; PUT replaces the claim's whole env.
type SandboxEnv struct {
	Env types.Env `json:"env"`
}

// SandboxEnvPatch is the wire body of PATCH /v1/sandboxes/{id}/env: entries to set, null to remove.
type SandboxEnvPatch struct {
	Env types.EnvPatch `json:"env"`
}

// SandboxTun is the wire body of PUT /v1/sandboxes/{id}/tun; an omitted field keeps the claim's value, and an empty profile means "default".
type SandboxTun struct {
	Enabled *bool   `json:"enabled,omitempty"`
	Profile *string `json:"profile,omitempty"`
}

// TenantsRequest is the wire body of PUT /v1/tenants: the whole tenant set, an entry without a token keeping that tenant's.
type TenantsRequest struct {
	Tenants []tenants.TenantSpec `json:"tenants"`
}

// TenantRequest is the wire body of PUT /v1/tenants/{name}; an empty token keeps an existing tenant's.
type TenantRequest struct {
	Token       string `json:"token,omitempty"`
	MaxClaims   int    `json:"max_claims,omitzero"`
	EgressClass string `json:"egress_class,omitempty"`
}

// PoolUpdateRequest is the wire body of PUT /v1/pools; omitted pools are drained.
type PoolUpdateRequest struct {
	Pools []config.PoolSpec `json:"pools"`
}

// UsageResponse is the wire reply of GET /v1/usage; Next is set when the page is full.
type UsageResponse struct {
	Events []usage.Record `json:"events"`
	Next   int64          `json:"next,omitzero"`
}

// Server serves the control plane for one node.
type Server struct {
	mgr       Manager
	dialer    Dialer
	placer    Placer
	prober    CheckpointProber
	probeKey  []byte
	apiToken  string
	apiNext   string
	operator  string
	opNext    string
	advertise string
	preview   *PreviewServer
	reload    ConfigReloader
	usage     UsageReader
	noSplice  bool

	execBudget *semaphore.Weighted

	claimRedirects atomic.Uint64

	relayMu     sync.Mutex
	relays      map[net.Conn]io.Closer // client conn → what its relay holds open
	relayClosed bool
	relayWG     sync.WaitGroup
}

// New returns a Server; an empty apiToken leaves node-level endpoints open, and tenants resolve through mgr.
func New(apiToken, advertise string, mgr Manager, dialer Dialer, placer Placer, prober CheckpointProber, probeKey []byte, preview *PreviewServer) *Server {
	if host, _, err := net.SplitHostPort(advertise); err == nil && !config.RoutableHost(host) {
		advertise = ""
	}
	return &Server{
		mgr:       mgr,
		dialer:    dialer,
		placer:    placer,
		prober:    prober,
		probeKey:  probeKey,
		apiToken:  apiToken,
		advertise: advertise,
		preview:   preview,
		relays:    map[net.Conn]io.Closer{},

		execBudget: semaphore.NewWeighted(execBufferBudget),
	}
}

// SetConfigReload wires the reload POST /v1/config/reload runs; set it before serving.
func (s *Server) SetConfigReload(f ConfigReloader) {
	s.reload = f
}

// SetUsage serves GET /v1/usage from u; set it before serving.
func (s *Server) SetUsage(u UsageReader) {
	s.usage = u
}

// SetTokens admits operator with root authority on operatorRoutes alone, and the next tokens as their current ones; set it before serving.
func (s *Server) SetTokens(operator, apiNext, operatorNext string) {
	s.operator, s.apiNext, s.opNext = operator, apiNext, operatorNext
}

// NoRxSplice copies client bytes to guests in user space; call it before serving.
func (s *Server) NoRxSplice() { s.noSplice = true }

// Handler builds the route table.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/claim", s.requireToken(s.handleClaim))
	mux.HandleFunc("GET /v1/volumes", s.requireToken(s.handleVolumes))
	mux.HandleFunc("PUT /v1/volumes/{name}", s.requireRoot(s.handleVolumeRegistration))
	mux.HandleFunc("DELETE /v1/volumes/{name}", s.requireRoot(s.handleVolumeRegistration))
	mux.HandleFunc("POST /v1/sandboxes/{id}/release", s.handleSandboxVerb("release", s.mgr.Release))
	mux.HandleFunc("POST /v1/sandboxes/{id}/hibernate", s.handleSandboxVerb("hibernate", s.mgr.Hibernate))
	mux.HandleFunc("POST /v1/sandboxes/{id}/wake", s.handleSandboxVerb("wake", s.mgr.Wake))
	mux.HandleFunc("GET /v1/sandboxes/{id}/volumes", s.requireToken(s.handleSandboxVolumes))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/volumes", s.requireToken(s.handleSandboxVolumes))
	mux.HandleFunc("PATCH /v1/sandboxes/{id}/volumes", s.requireToken(s.handleSandboxVolumes))
	mux.HandleFunc("POST /v1/sandboxes/{id}/renew", s.handleRenew)
	mux.HandleFunc("GET /v1/sandboxes/{id}", s.requireRoot(s.handleSandbox))
	mux.HandleFunc("GET /v1/sandboxes/{id}/stats", s.requireRoot(s.handleSandboxStats))
	mux.HandleFunc("GET /v1/stats", s.requireRoot(s.handleAllStats))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/instance-metadata", s.requireRoot(s.handleInstanceMetadata))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/tun", s.requireRoot(s.handleSetTun))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/egress-limit", s.requireRoot(handleBodyVerb("egress limit", "set egress limit failed", types.EgressLimit.Validate, s.mgr.SetEgressLimit)))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/cpu-weight", s.requireRoot(handleBodyVerb("cpu weight", "set cpu weight failed", validCPUWeight, s.setCPUWeight)))
	mux.HandleFunc("POST /v1/sandboxes/{id}/balloon", s.requireRoot(s.handleSetBalloon))
	mux.HandleFunc("POST /v1/sandboxes/{id}/resize", s.requireRoot(handleBodyVerb("resize", "resize failed", nil, s.resize)))
	mux.HandleFunc("GET /v1/sandboxes/{id}/env", s.requireToken(s.handleGetEnv))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/env", s.requireToken(handleBodyVerb("env", "set env failed", validEnv, s.setEnv)))
	mux.HandleFunc("PATCH /v1/sandboxes/{id}/env", s.requireToken(handleBodyVerb("env", "patch env failed", validEnvPatch, s.patchEnv)))
	mux.HandleFunc("POST /v1/sandboxes/{id}/fork", s.requireToken(s.handleFork))
	mux.HandleFunc("POST /v1/sandboxes/{id}/promote", s.requireToken(s.handlePromote))
	mux.HandleFunc("POST /v1/sandboxes/{id}/preview", s.requireToken(s.handlePreview))
	mux.HandleFunc("POST /v1/sandboxes/{id}/checkpoint", s.requireToken(s.handleCheckpoint))
	mux.HandleFunc("POST /v1/checkpoints/{id}/claim", s.requireToken(s.handleClaimCheckpoint))
	mux.HandleFunc("GET /v1/checkpoints", s.requireToken(s.handleListCheckpoints))
	mux.HandleFunc("GET /v1/checkpoints/{id}/blob", s.requireRoot(s.handleCheckpointBlob))
	mux.HandleFunc("HEAD /v1/checkpoints/{id}/blob", s.handleCheckpointProbe)
	mux.HandleFunc("DELETE /v1/checkpoints/{id}", s.requireToken(s.handleDeleteCheckpoint))
	mux.HandleFunc("DELETE /v1/templates", s.requireToken(s.handleDeleteTemplate))
	mux.HandleFunc("PUT /v1/templates/labels", s.requireToken(s.handleSetTemplateLabels))
	mux.HandleFunc("PUT /v1/pools", s.requireRoot(s.handlePutPools))
	mux.HandleFunc("POST /v1/config/reload", s.requireRoot(s.handleReload))
	mux.HandleFunc("GET /v1/tenants", s.requireRoot(s.handleTenants))
	mux.HandleFunc("PUT /v1/tenants", s.requireRoot(s.handlePutTenants))
	mux.HandleFunc("PUT /v1/tenants/{name}", s.requireRoot(s.handlePutTenant))
	mux.HandleFunc("DELETE /v1/tenants/{name}", s.requireRoot(s.handleDeleteTenant))
	mux.HandleFunc("POST /v1/sandboxes/{id}/move", s.requireRoot(s.handleMove))
	mux.HandleFunc("POST /v1/moves/{id}", s.requireRoot(s.handleAdmitMove))
	mux.HandleFunc("PUT /v1/moves/{id}/rounds/{n}", s.requireRoot(s.handleMoveRound))
	mux.HandleFunc("POST /v1/moves/{id}/commit", s.requireRoot(handleBodyVerb("commit move", "commit move failed", nil, s.commitMove)))
	mux.HandleFunc("DELETE /v1/moves/{id}", s.requireRoot(s.handleDropMove))
	mux.HandleFunc("POST /v1/drain", s.requireRoot(s.handleDrain))
	mux.HandleFunc("DELETE /v1/drain", s.requireRoot(s.handleUndrain))
	mux.HandleFunc("POST /v1/cordon", s.requireRoot(s.handleCordon))
	mux.HandleFunc("DELETE /v1/cordon", s.requireRoot(s.handleUncordon))
	mux.HandleFunc("GET /v1/usage", s.requireRoot(s.handleUsage))
	mux.HandleFunc("GET /v1/sandboxes/{id}/agent", s.handleAgent)
	mux.HandleFunc("GET /v1/sandboxes/{id}/ports/{port}", s.handlePort)
	mux.HandleFunc("POST /v1/sandboxes/{id}/exec", s.handleExec)
	mux.HandleFunc("GET /v1/sandboxes/{id}/owner", s.handleOwner)
	mux.HandleFunc("GET /v1/info", s.requireRoot(s.handleInfo))
	mux.HandleFunc("GET /v1/peers", s.requireToken(s.handlePeers))
	mux.HandleFunc("GET /v1/sandboxes", s.requireToken(s.handleSandboxes))
	mux.HandleFunc("GET /metrics", s.requireRoot(s.handleMetrics))
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	if s.preview != nil {
		mux.HandleFunc("/p/{token}/", s.preview.serve)
	}
	return mux
}

func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[ClaimRequest](w, r)
	if !ok || !validRequest(w, types.ValidateClaimRef("claim_ref", req.ClaimRef), req.Metadata.Validate(), req.OnExpire.Validate(), req.Env.Validate(), types.ValidateCPUWeight(req.CPUWeight)) {
		return
	}
	key := req.Key()
	tenant := tenantFrom(r.Context())
	if req.CPUWeight != 0 && (tenant != "" || s.rootCaller(r) == callerOperator) {
		writeErr(w, http.StatusForbidden, "cpu_weight: root token required")
		return
	}
	if len(req.Volumes) > 0 {
		if s.rootCaller(r) == callerOperator {
			writeErr(w, http.StatusForbidden, "operator token cannot claim volumes")
			return
		}
		s.handleVolumeClaim(w, r, req, key, key.Hash(), tenant)
		return
	}

	o := claimOptions(req, tenantRecordFrom(r.Context()))
	var sb *types.Sandbox
	err := pool.ErrNoWarm
	if !req.RequirePromoted {
		sb, err = s.mgr.ClaimWarm(r.Context(), key, o)
	}
	if errors.Is(err, pool.ErrNoWarm) {
		if s.redirectClaim(r.Context(), w, req, key, key.Hash(), tenant) {
			s.claimRedirects.Add(1)
			return
		}
		sb, err = s.mgr.ClaimProvision(r.Context(), key, o)
	}
	if errors.Is(err, pool.ErrQuota) && s.placer != nil && !req.NoRedirect && !req.RequirePromoted &&
		s.writeRedirect(w, s.quotaPeers(key.Hash())) {
		s.claimRedirects.Add(1)
		return
	}
	writeResult(w, r, "claim", key.Template, "provisioning failed", err, func() {
		writeJSON(w, http.StatusOK, s.claimResponse(sb))
	})
}

func (s *Server) handleVolumeClaim(w http.ResponseWriter, r *http.Request, req ClaimRequest, key types.PoolKey, hash, tenant string) {
	volumes, err := types.ValidateVolumes(req.Volumes)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("%v: %v", pool.ErrBadVolume, err))
		return
	}
	req.Volumes = volumes
	redirected, err := s.redirectVolumeClaim(r.Context(), w, &req, key, hash, tenant)
	if err != nil {
		writeResult(w, r, "claim", key.Template, "provisioning failed", err, func() {})
		return
	}
	if redirected {
		s.claimRedirects.Add(1)
		return
	}
	var sb *types.Sandbox
	o := claimOptions(req, tenantRecordFrom(r.Context()))
	if req.RequirePromoted {
		sb, err = s.mgr.ClaimProvision(r.Context(), key, o)
	} else {
		sb, err = s.mgr.ClaimWarm(r.Context(), key, o)
		if errors.Is(err, pool.ErrNoWarm) {
			if s.placer != nil && !req.NoRedirect && s.writeRedirect(w, s.placer.VolumeCandidates(hash, types.VolumeNames(req.Volumes))) {
				s.claimRedirects.Add(1)
				return
			}
			sb, err = s.mgr.ClaimProvision(r.Context(), key, o)
		}
	}
	writeResult(w, r, "claim", key.Template, "provisioning failed", err, func() {
		writeJSON(w, http.StatusOK, s.claimResponse(sb))
	})
}

func (s *Server) handleVolumes(w http.ResponseWriter, r *http.Request) {
	var holders map[string]int
	if s.placer != nil {
		holders = s.placer.VolumeHolders()
	}
	writeJSON(w, http.StatusOK, VolumeListResponse{
		Volumes: s.mgr.Volumes(tenantFrom(r.Context()), holders),
	})
}

func (s *Server) redirectVolumeClaim(ctx context.Context, w http.ResponseWriter, req *ClaimRequest, key types.PoolKey, hash, tenant string) (bool, error) {
	names := types.VolumeNames(req.Volumes)
	localVolumes, err := s.mgr.VolumePlacement(key, tenant, names)
	if err != nil {
		return false, err
	}

	localTemplate := s.mgr.HasPromotedTemplate(ctx, key, tenant)
	pooled := s.mgr.HasPoolGolden(key)
	var templateOwners []string
	if s.placer != nil && !pooled {
		templateOwners = s.templateOwners(s.placer.TemplateOwners, hash, tenant)
	}
	promoted := req.RequirePromoted || localTemplate || len(templateOwners) > 0
	req.RequirePromoted = promoted
	if localVolumes && (!promoted || localTemplate || pooled) {
		return false, nil
	}
	missing := pool.ErrVolumeUnavailable
	if localVolumes {
		missing = pool.ErrUnknownTemplate
	}
	if s.placer == nil || req.NoRedirect {
		return false, missing
	}

	var owners []string
	if promoted {
		owners = s.templateOwners(func(probe string) []string {
			return s.placer.TemplateVolumeOwners(probe, names)
		}, hash, tenant)
	} else {
		owners = s.placer.VolumeCandidates(hash, names)
	}
	if len(owners) == 0 {
		owners = s.placer.VolumeOwners(names)
	}
	if len(owners) == 0 {
		return false, missing
	}
	writeJSON(w, http.StatusOK, ClaimResponse{Redirect: s.clientAddrs(owners), RequirePromoted: promoted})
	return true, nil
}

func (s *Server) templateOwners(query func(string) []string, hash, tenant string) []string {
	if tenant == "" {
		return query(types.TemplateGossipHash(hash, types.TemplateRootScope))
	}
	probes := []string{types.TemplateGossipHash(hash, tenant), types.TemplateGossipHash(hash, "")}
	var owners []string
	for _, probe := range probes {
		for _, owner := range query(probe) {
			if !slices.Contains(owners, owner) {
				owners = append(owners, owner)
			}
		}
	}
	return owners
}

// quotaPeers prefers warm peers; a pool with no warm target gossips zero, so any peer serving it is next.
func (s *Server) quotaPeers(hash string) []string {
	if peers := s.placer.Candidates(hash); len(peers) > 0 {
		return peers
	}
	return s.placer.PoolPeers(hash)
}

func (s *Server) redirectClaim(ctx context.Context, w http.ResponseWriter, req ClaimRequest, key types.PoolKey, hash, tenant string) bool {
	if s.placer == nil || req.NoRedirect {
		return false
	}
	if !req.RequirePromoted && s.writeRedirect(w, s.placer.Candidates(hash)) {
		return true
	}
	owners := s.templateOwners(s.placer.TemplateOwners, hash, tenant)
	if len(owners) == 0 || s.mgr.HasGolden(ctx, key, tenant) {
		return false
	}
	writeJSON(w, http.StatusOK, ClaimResponse{Redirect: s.clientAddrs(owners), RequirePromoted: true})
	return true
}

func (s *Server) handleSandbox(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	sb, ok := s.mgr.Sandbox(id)
	if !ok {
		writePoolErr(w, pool.ErrUnknownSandbox)
		return
	}
	switch s.rootCaller(r) {
	case "":
		sb.Token = ""
	case callerOperator:
		if sb.Token != "" {
			s.mgr.AuditTokenRead(r.Context(), id)
		}
	}
	writeJSON(w, http.StatusOK, sb)
}

func (s *Server) handleSandboxes(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	filter, err := metadataFilter(query["metadata"])
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var limit int
	if raw := query.Get("limit"); raw != "" {
		if limit, err = pageLimit(raw); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	scope := cmp.Or(tenantFrom(r.Context()), query.Get("tenant"))
	resp := SandboxListResponse{Sandboxes: s.mgr.Sandboxes(scope, query.Get("claim_ref"), filter, query.Get("after"), limit)}
	if limit > 0 && len(resp.Sandboxes) == limit {
		resp.Next = resp.Sandboxes[limit-1].ID
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSandboxStats(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	st, ok := s.mgr.Stats(r.Context(), id)
	if !ok {
		writePoolErr(w, pool.ErrUnknownSandbox)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleAllStats(w http.ResponseWriter, r *http.Request) {
	all, err := s.mgr.AllStats(r.Context())
	if err != nil {
		log.WithFunc("server.handleAllStats").Error(r.Context(), err, "read stats")
		writeErr(w, http.StatusServiceUnavailable, "vm listing failed; retry")
		return
	}
	writeJSON(w, http.StatusOK, StatsListResponse{Sandboxes: all})
}

func (s *Server) handleInstanceMetadata(w http.ResponseWriter, r *http.Request) {
	doc, err := io.ReadAll(io.LimitReader(r.Body, maxMetadataDoc+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if v := jsontext.Value(doc); len(doc) > maxMetadataDoc || v.Kind() != '{' || !v.IsValid() {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("instance metadata must be one JSON object of at most %d bytes", maxMetadataDoc))
		return
	}
	id := r.PathValue("id")
	err = s.mgr.SetInstanceMetadata(r.Context(), id, doc)
	writeResult(w, r, "instance metadata", id, "instance metadata failed", err, noContent(w))
}

func (s *Server) handleGetEnv(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	env, err := s.mgr.Env(id, tenantFrom(r.Context()))
	writeResult(w, r, "env", id, "read env failed", err, func() {
		writeJSON(w, http.StatusOK, SandboxEnv{Env: env})
	})
}

func (s *Server) setEnv(ctx context.Context, id string, req SandboxEnv) error {
	return s.mgr.SetEnv(ctx, id, req.Env, tenantFrom(ctx))
}

func (s *Server) patchEnv(ctx context.Context, id string, req SandboxEnvPatch) error {
	return s.mgr.PatchEnv(ctx, id, req.Env, tenantFrom(ctx))
}

func (s *Server) handleSetTun(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[SandboxTun](w, r)
	if !ok {
		return
	}
	if p := req.Profile; p != nil && *p != "" && !types.NameRe.MatchString(*p) {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("profile %q must match %s", *p, types.NameRe))
		return
	}
	id := r.PathValue("id")
	err := s.mgr.SetTun(r.Context(), id, req.Enabled, req.Profile)
	writeResult(w, r, "tun", id, "set tun failed", err, noContent(w))
}

func (s *Server) handleSetBalloon(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[BalloonRequest](w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	b, err := s.mgr.SetBalloon(r.Context(), id, req.Target)
	writeResult(w, r, "balloon", id, "balloon failed", err, func() { writeJSON(w, http.StatusOK, b) })
}

func (s *Server) resize(ctx context.Context, id string, req ResizeRequest) error {
	return s.mgr.Resize(ctx, id, req.Size)
}

func (s *Server) setCPUWeight(ctx context.Context, id string, req CPUWeightRequest) error {
	return s.mgr.SetCPUWeight(ctx, id, req.CPUWeight)
}

func (s *Server) handleSandboxVerb(verb string, do func(ctx context.Context, id string, cred pool.Cred) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cred, r, ok := s.sandboxCred(w, r)
		if !ok {
			return
		}
		id := r.PathValue("id")
		err := do(r.Context(), id, cred)
		writeResult(w, r, verb, id, verb+" failed", err, noContent(w))
	}
}

func (s *Server) handleRenew(w http.ResponseWriter, r *http.Request) {
	cred, r, ok := s.sandboxCred(w, r)
	if !ok {
		return
	}
	req, ok := decodeOptionalBody[RenewRequest](w, r)
	if !ok || !validRequest(w, req.OnExpire.Validate()) {
		return
	}
	id := r.PathValue("id")
	deadline, err := s.mgr.Renew(r.Context(), id, cred, req.TTL(), req.OnExpire)
	writeResult(w, r, "renew", id, "renew failed", err, func() {
		writeJSON(w, http.StatusOK, RenewResponse{Deadline: deadline})
	})
}

func (s *Server) handleFork(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[ForkRequest](w, r)
	if !ok || !validRequest(w, types.ValidateClaimRef("claim_ref_prefix", req.ClaimRefPrefix), req.OnExpire.Validate()) {
		return
	}
	id := r.PathValue("id")
	children, err := s.mgr.Fork(r.Context(), id, s.bodyCred(r, req.Token), req.Count, req.TTL(), req.OnExpire, req.ClaimRefPrefix)
	writeResult(w, r, "fork", id, "fork failed", err, func() {
		resp := ForkResponse{Children: make([]ClaimResponse, len(children))}
		for i, c := range children {
			resp.Children[i] = s.claimResponse(c)
		}
		writeJSON(w, http.StatusOK, resp)
	})
}

func (s *Server) handlePromote(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[PromoteRequest](w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	key, digest, err := s.mgr.Promote(r.Context(), id, s.bodyCred(r, req.Token), req.Template, tenantFrom(r.Context()))
	writeResult(w, r, "promote", id, "promote failed", err, func() {
		writeJSON(w, http.StatusOK, PromoteResponse{Key: key, ContentDigest: digest})
	})
}

func (s *Server) handleCheckpoint(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[CheckpointRequest](w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	ckpt, err := s.mgr.Checkpoint(r.Context(), id, s.bodyCred(r, req.Token), req.Name, tenantFrom(r.Context()))
	writeResult(w, r, "checkpoint", id, "checkpoint failed", err, func() {
		writeJSON(w, http.StatusOK, CheckpointResponse{Checkpoint: ckpt})
	})
}

func (s *Server) handleClaimCheckpoint(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[CheckpointClaimRequest](w, r)
	if !ok || !validRequest(w, req.Metadata.Validate(), req.OnExpire.Validate(), req.Env.Validate()) {
		return
	}
	ckptID := r.PathValue("id")
	o := forTenant(pool.ClaimOptions{TTL: req.TTL(), OnExpire: req.OnExpire, Metadata: req.Metadata, Env: req.Env}, tenantRecordFrom(r.Context()))
	sb, err := s.mgr.ClaimCheckpoint(r.Context(), ckptID, o)
	if errors.Is(err, pool.ErrUnknownCheckpoint) {
		if !req.NoRedirect && s.prober != nil && s.writeRedirect(w, s.prober.Owners(r.Context(), ckptID)) {
			s.claimRedirects.Add(1)
			return
		}
		sb, err = s.mgr.ClaimCheckpointHeal(r.Context(), ckptID, o)
	}
	writeResult(w, r, "claim checkpoint", ckptID, "provisioning failed", err, func() {
		writeJSON(w, http.StatusOK, s.claimResponse(sb))
	})
}

func (s *Server) handleCheckpointBlob(w http.ResponseWriter, r *http.Request) {
	ckptID := r.PathValue("id")
	dir, meta, release, err := s.mgr.FetchCheckpoint(r.Context(), ckptID)
	writeResult(w, r, "fetch checkpoint", ckptID, "fetch checkpoint failed", err, func() {
		defer release()
		w.Header().Set("Content-Type", "application/x-tar")
		w.WriteHeader(http.StatusOK)
		if err := peer.TarRecord(dir, meta, w); err != nil {
			log.WithFunc("server.handleCheckpointBlob").Error(r.Context(), err, "stream checkpoint")
		}
	})
}

func (s *Server) handleCheckpointProbe(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if len(s.probeKey) > 0 && !peer.VerifyProbeMAC(s.probeKey, id, r.Header.Get(peer.ProbeHeader)) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if s.mgr.HasCheckpoint(r.Context(), id) {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

func (s *Server) handleListCheckpoints(w http.ResponseWriter, r *http.Request) {
	ckpts, err := s.mgr.Checkpoints(r.Context(), tenantFrom(r.Context()))
	writeResult(w, r, "list checkpoints", "", "list checkpoints failed", err, func() {
		writeJSON(w, http.StatusOK, CheckpointListResponse{Checkpoints: ckpts})
	})
}

func (s *Server) handleDeleteCheckpoint(w http.ResponseWriter, r *http.Request) {
	scope := pool.DeleteFleet
	if r.URL.Query().Get("no_forward") != "" {
		scope = pool.DeleteLocal
	}
	id := r.PathValue("id")
	err := s.mgr.DeleteCheckpoint(r.Context(), id, tenantFrom(r.Context()), scope)
	if s.prober != nil {
		s.prober.Forget(id)
	}
	writeResult(w, r, "delete checkpoint", id, "delete checkpoint failed", err, noContent(w))
}

func (s *Server) handleDeleteTemplate(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key := templateKey(q)
	err := s.mgr.DeleteTemplate(r.Context(), key, tenantFrom(r.Context()), q.Get("digest"))
	if errors.Is(err, pool.ErrUnknownTemplate) && s.placer != nil && q.Get("no_redirect") == "" &&
		s.writeRedirect(w, s.templateOwners(s.placer.TemplateOwners, key.Hash(), tenantFrom(r.Context()))) {
		return
	}
	writeResult(w, r, "delete template", key.Template, "delete template failed", err, noContent(w))
}

func (s *Server) handleSetTemplateLabels(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[TemplateLabelsRequest](w, r)
	if !ok || !validRequest(w, req.Labels.Validate()) {
		return
	}
	q := r.URL.Query()
	key := templateKey(q)
	err := s.mgr.SetTemplateLabels(r.Context(), key, req.Labels, tenantFrom(r.Context()), q.Get("digest"))
	writeResult(w, r, "template labels", key.Template, "set template labels failed", err, noContent(w))
}

func (s *Server) handleOwner(w http.ResponseWriter, r *http.Request) {
	cred, r, ok := s.sandboxCred(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	_, err := s.mgr.AgentSocket(id, cred)
	if errors.Is(err, pool.ErrLeaseLost) {
		writeErr(w, http.StatusNotFound, "not owned here")
		return
	}
	if err != nil {
		adopted, adoptErr := s.mgr.Adopt(r.Context(), id, cred, r.URL.Query().Get("room") != "")
		switch {
		case adoptErr != nil:
			writeResult(w, r, "adopt", id, "adopt archived sandbox failed", adoptErr, nil)
			return
		case !adopted:
			writeErr(w, http.StatusNotFound, "not owned here")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"owner_addr": s.advertise})
}

func (s *Server) handlePutPools(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[PoolUpdateRequest](w, r)
	if !ok {
		return
	}
	err := s.mgr.SetPools(r.Context(), req.Pools)
	writeResult(w, r, "set pools", "", "set pools failed", err, func() { s.handleInfo(w, r) })
}

func (s *Server) handleReload(w http.ResponseWriter, r *http.Request) {
	res, err := s.reload(r.Context())
	writeResult(w, r, "config reload", "", "config reload failed", err, func() { writeJSON(w, http.StatusOK, res) })
}

func (s *Server) handleTenants(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, err := pageLimit(q.Get("limit"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	page, err := s.mgr.Tenants(r.Context(), q.Get("after"), limit)
	writeResult(w, r, "tenants", "", "list tenants failed", err, func() { writeJSON(w, http.StatusOK, page) })
}

func (s *Server) handlePutTenants(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[TenantsRequest](w, r)
	if !ok {
		return
	}
	err := s.mgr.SetTenants(r.Context(), req.Tenants)
	writeResult(w, r, "tenants", "", "set tenants failed", err, func() { s.handleTenants(w, r) })
}

func (s *Server) handlePutTenant(w http.ResponseWriter, r *http.Request) {
	req, ok := decodeBodyStrict[TenantRequest](w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	err := s.mgr.PutTenant(r.Context(), tenants.TenantSpec{Name: name, Token: req.Token, MaxClaims: req.MaxClaims, EgressClass: req.EgressClass})
	writeResult(w, r, "tenant", name, "put tenant failed", err, noContent(w))
}

func (s *Server) handleDeleteTenant(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	err := s.mgr.DeleteTenant(r.Context(), name)
	writeResult(w, r, "tenant", name, "delete tenant failed", err, noContent(w))
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("evacuate") != "" {
		s.mgr.Evacuate(r.Context())
	} else {
		s.mgr.Drain(r.Context())
	}
	s.handleInfo(w, r)
}

func (s *Server) handleUndrain(w http.ResponseWriter, r *http.Request) {
	s.mgr.Undrain()
	s.handleInfo(w, r)
}

func (s *Server) handleCordon(w http.ResponseWriter, r *http.Request) {
	writeResult(w, r, "cordon", "", "cordon failed", s.mgr.Cordon(r.Context()), func() { s.handleInfo(w, r) })
}

func (s *Server) handleUncordon(w http.ResponseWriter, r *http.Request) {
	writeResult(w, r, "uncordon", "", "uncordon failed", s.mgr.Uncordon(r.Context()), func() { s.handleInfo(w, r) })
}

func (s *Server) handlePeers(w http.ResponseWriter, _ *http.Request) {
	var peers []string
	if s.placer != nil {
		peers = s.placer.PeerAddrs()
	}
	writeJSON(w, http.StatusOK, map[string][]string{"peers": s.clientAddrs(peers)})
}

func (s *Server) handleInfo(w http.ResponseWriter, _ *http.Request) {
	pools, g := s.mgr.Info()
	resp := InfoResponse{
		Pools: pools, Templates: s.mgr.Templates(), Claimed: g.Claimed, Running: g.Running, MaxRunning: g.MaxRunning, Hibernated: g.Hibernated, Archived: g.Archived, Failed: g.Failed,
		Draining: g.Draining, Cordoned: g.Cordoned, Evacuating: g.Evacuating, AtCapacity: g.AtCapacity, AtCapacityReason: g.AtCapacityReason,
		AdvertiseAddr: s.advertise,
	}
	if s.placer != nil {
		resp.Peers = s.clientAddrs(s.placer.PeerAddrs())
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	_, _ = io.WriteString(w, "ok")
}

func (s *Server) requireToken(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant, caller, err := s.resolveScope(r)
		switch {
		case errors.Is(err, errOperatorRoute):
			writeErr(w, http.StatusForbidden, err.Error())
			return
		case errors.Is(err, pool.ErrTenantStoreDown):
			writePoolErr(w, err)
			return
		case err != nil:
			writeErr(w, http.StatusUnauthorized, "invalid api token")
			return
		}
		if tenant != nil {
			r = r.WithContext(withTenant(r.Context(), tenant))
		}
		next(w, s.withCaller(r, caller))
	}
}

func (s *Server) requireRoot(next http.HandlerFunc) http.HandlerFunc {
	return s.requireToken(func(w http.ResponseWriter, r *http.Request) {
		if tenantFrom(r.Context()) != "" {
			writeErr(w, http.StatusForbidden, "root token required")
			return
		}
		next(w, r)
	})
}

func (s *Server) rootCaller(r *http.Request) string {
	token, ok := bearerToken(r)
	if !ok {
		return ""
	}
	caller, _ := s.authority(r, token)
	return caller
}

func (s *Server) authority(r *http.Request, token string) (string, error) {
	switch {
	case tokenMatches(s.apiToken, token) || tokenMatches(s.apiNext, token):
		return callerRoot, nil
	case !tokenMatches(s.operator, token) && !tokenMatches(s.opNext, token):
		return "", nil
	case operatorRoutes[r.Pattern]:
		return callerOperator, nil
	}
	return "", errOperatorRoute
}

func (s *Server) bodyCred(r *http.Request, bodyToken string) pool.Cred {
	return pool.Cred{Token: bodyToken, Operator: bodyToken == "" && s.rootCaller(r) != ""}
}

func (s *Server) resolveScope(r *http.Request) (*tenants.TenantRecord, string, error) {
	if s.apiToken == "" {
		return nil, callerRoot, nil
	}
	token, ok := bearerToken(r)
	if !ok {
		return nil, "", pool.ErrUnknownTenant
	}
	if caller, err := s.authority(r, token); err != nil || caller != "" {
		return nil, caller, err
	}
	tenant, err := s.mgr.TenantByToken(r.Context(), token)
	return tenant, "", err
}

func (s *Server) withCaller(r *http.Request, caller string) *http.Request {
	if caller == "" || !s.mgr.AuditEnabled() {
		return r
	}
	return r.WithContext(pool.WithCaller(r.Context(), caller))
}

func (s *Server) claimResponse(sb *types.Sandbox) ClaimResponse {
	return ClaimResponse{
		ID: sb.ID, Token: sb.Token, Deadline: sb.Deadline,
		OwnerAddr: s.advertise, FromCheckpoint: sb.FromCheckpoint, TemplateDigest: sb.TemplateDigest,
		Volumes: sb.Volumes, NetRoute: s.mgr.NetRoute(sb),
	}
}

func claimOptions(req ClaimRequest, tenant *tenants.TenantRecord) pool.ClaimOptions {
	return forTenant(pool.ClaimOptions{
		TTL: req.TTL(), OnExpire: req.OnExpire, ClaimRef: req.ClaimRef, Metadata: req.Metadata, Volumes: req.Volumes,
		NoEgress: req.Egress != nil && !*req.Egress, RequirePromoted: req.RequirePromoted, Env: req.Env, CPUWeight: req.CPUWeight,
	}, tenant)
}

func forTenant(o pool.ClaimOptions, tenant *tenants.TenantRecord) pool.ClaimOptions {
	if tenant != nil {
		o.Tenant, o.EgressClass = tenant.Name, tenant.EgressClass
	}
	return o
}

func tokenMatches(want, got string) bool {
	return want != "" && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func templateKey(q url.Values) types.PoolKey {
	return types.PoolKey{Template: q.Get("template"), Net: types.NetShape(q.Get("net")), Size: types.Size(q.Get("size"))}.Defaulted()
}

func validEnv(req SandboxEnv) error {
	return req.Env.Validate()
}

func validEnvPatch(req SandboxEnvPatch) error {
	return req.Env.Validate()
}

func validCPUWeight(req CPUWeightRequest) error {
	return types.ValidateCPUWeight(req.CPUWeight)
}
