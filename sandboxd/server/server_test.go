package server

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/protocol/wire"
	"github.com/cocoonstack/sandbox/sandboxd/config"
	"github.com/cocoonstack/sandbox/sandboxd/pool"
	"github.com/cocoonstack/sandbox/sandboxd/store/peer"
	"github.com/cocoonstack/sandbox/sandboxd/tenants"
	"github.com/cocoonstack/sandbox/sandboxd/tunnet"
	"github.com/cocoonstack/sandbox/sandboxd/types"
)

func TestOwnerAddrOmitsAnUnspecifiedHost(t *testing.T) {
	for advertise, want := range map[string]string{":7777": "", "0.0.0.0:7777": "", "[::]:7777": "", "10.0.0.5:7777": "10.0.0.5:7777"} {
		srv := New("", advertise, &fakeManager{}, &fakeDialer{}, nil, nil, nil, nil)
		if got := srv.claimResponse(&types.Sandbox{ID: "sb_1"}).OwnerAddr; got != want {
			t.Errorf("advertise %q: owner_addr %q, want %q", advertise, got, want)
		}
	}
}

func TestClaimFillsTheDefaultKeyAndTTL(t *testing.T) {
	var gotKey types.PoolKey
	var gotTTL time.Duration
	mgr := &fakeManager{
		claim: func(_ context.Context, key types.PoolKey, ttl time.Duration) (*types.Sandbox, error) {
			gotKey, gotTTL = key, ttl
			return &types.Sandbox{
				ID: "sb_1", Token: "tok", Deadline: time.Unix(42, 0).UTC(),
				TemplateDigest: "sha256:claim-digest",
			}, nil
		},
	}
	ts := newTestServer(t, "", mgr, nil)

	resp := postJSON(t, ts.URL+"/v1/claim", "", `{"template":"rt:24.04","ttl_seconds":60}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	cr := decodeJSON[ClaimResponse](t, resp.Body)
	if cr.ID != "sb_1" || cr.Token != "tok" || !cr.Deadline.Equal(time.Unix(42, 0)) {
		t.Errorf("got %+v", cr)
	}
	if cr.TemplateDigest != "sha256:claim-digest" {
		t.Errorf("template digest %q, want sha256:claim-digest", cr.TemplateDigest)
	}
	want := types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeSmall}
	if gotKey != want {
		t.Errorf("key %+v, want defaults %+v", gotKey, want)
	}
	if gotTTL != time.Minute {
		t.Errorf("ttl %v, want 1m", gotTTL)
	}
}

func TestClaimCarriesAnEgressOptOut(t *testing.T) {
	for body, want := range map[string]bool{
		`{"template":"rt:24.04"}`:                false,
		`{"template":"rt:24.04","egress":true}`:  false,
		`{"template":"rt:24.04","egress":false}`: true,
	} {
		mgr := &fakeManager{netRoute: types.NetRouteRelay}
		ts := newTestServer(t, "", mgr, nil)
		resp := postJSON(t, ts.URL+"/v1/claim", "", body)
		var cr ClaimResponse
		decodeErr := json.UnmarshalRead(resp.Body, &cr)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || decodeErr != nil || mgr.gotNoEgress != want || cr.NetRoute != types.NetRouteRelay {
			t.Errorf("%s: status %d no_egress %v route %q (%v), want 200, %v and the manager's route", body, resp.StatusCode, mgr.gotNoEgress, cr.NetRoute, decodeErr, want)
		}
	}
}

func TestClaimMapsEachManagerErrorToItsStatus(t *testing.T) {
	tests := []struct {
		name string
		body string
		err  error
		want int
	}{
		{"bad json", `{oops`, nil, http.StatusBadRequest},
		{"bad key", `{"template":"rt:24.04","net":"lan"}`, fmt.Errorf("%w: unknown net", pool.ErrBadKey), http.StatusBadRequest},
		{"bad volume", `{"template":"rt:24.04","volumes":[{"name":"data"}]}`, fmt.Errorf("%w: unknown volume", pool.ErrBadVolume), http.StatusBadRequest},
		{"no egress", `{"template":"rt:24.04","net":"egress"}`, pool.ErrNoEgress, http.StatusConflict},
		{"volume busy", `{"template":"rt:24.04","volumes":[{"name":"data","mode":"rw"}]}`, fmt.Errorf("%w: volume %q", pool.ErrVolumeBusy, "data"), http.StatusConflict},
		{"volume needs recovery", `{"template":"rt:24.04","volumes":[{"name":"data"}]}`, fmt.Errorf("%w: volume %q", pool.ErrVolumeNeedsRecovery, "data"), http.StatusConflict},
		{"engine failure", `{"template":"rt:24.04"}`, errors.New("cocoon vm run: boom"), http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{
				claim: failClaim(tt.err),
			}
			ts := newTestServer(t, "", mgr, nil)
			if code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", "", tt.body); code != tt.want {
				t.Errorf("status %d, want %d", code, tt.want)
			}
		})
	}
}

func TestHibernateVolumeCaptureMapsConflict(t *testing.T) {
	mgr := &fakeManager{hibernate: func(string, string) error { return pool.ErrVolumeCapture }}
	ts := newTestServer(t, "", mgr, nil)
	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/hibernate", "tok", ""); code != http.StatusConflict {
		t.Errorf("status %d, want 409", code)
	}
}

func TestWindowsRefusalMapsConflictNamingTheTemplate(t *testing.T) {
	refusal := fmt.Errorf("%w: template %q: volumes", pool.ErrWindowsUnsupported, "win:11")
	mgr := &fakeManager{warmClaim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) { return nil, refusal }}
	ts := newTestServer(t, "", mgr, nil)
	code, body := bodyOf(t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"win:11","volumes":[{"name":"data"}]}`)
	if code != http.StatusConflict || !strings.Contains(string(body), `template \"win:11\": volumes`) {
		t.Errorf("reply %d %s, want 409 naming the template and field", code, body)
	}
}

func TestRenewGrantsAndReportsTheDeadline(t *testing.T) {
	want := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	var gotTTL time.Duration
	mgr := &fakeManager{renew: func(_, token string, ttl time.Duration) (time.Time, error) {
		gotTTL = ttl
		if token != "tok" {
			return time.Time{}, pool.ErrUnknownSandbox
		}
		return want, nil
	}}
	ts := newTestServer(t, "", mgr, nil)

	resp := postJSON(t, ts.URL+"/v1/sandboxes/sb_1/renew", "tok", `{"ttl_seconds":3600}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	got := decodeJSON[RenewResponse](t, resp.Body)
	if !got.Deadline.Equal(want) {
		t.Errorf("deadline %v, want %v", got.Deadline, want)
	}
	if gotTTL != time.Hour {
		t.Errorf("ttl %v, want 1h", gotTTL)
	}
}

func TestRenewWithoutABodyTakesTheNodeDefault(t *testing.T) {
	var gotTTL time.Duration
	called := false
	mgr := &fakeManager{renew: func(_, _ string, ttl time.Duration) (time.Time, error) {
		gotTTL, called = ttl, true
		return time.Now().Add(time.Minute), nil
	}}
	ts := newTestServer(t, "", mgr, nil)

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/renew", "tok", ""); code != http.StatusOK {
		t.Fatalf("status %d, want 200: an absent body is the documented way to ask for the default", code)
	}
	if !called || gotTTL != 0 {
		t.Errorf("manager saw ttl %v (called=%v), want the zero that means the node default", gotTTL, called)
	}
}

func TestBodyRoutesRefuseAKeyTheyDoNotDeclare(t *testing.T) {
	ps := NewPreviewServer("secret", "node:7777", "node:7777", &fakePreviewMgr{})
	ts := serveTestServer(t, New("", "node:7777", &fakeManager{}, &fakeDialer{}, nil, nil, nil, ps))
	for _, tt := range []struct{ path, body string }{
		{"/v1/claim", `{"Template":"rt:24.04"}`},
		{"/v1/claim", `{"template":"rt:24.04","egres":false}`},
		{"/v1/sandboxes/sb_1/fork", `{"token":"tok","count":1,"on_expir":"archive"}`},
		{"/v1/sandboxes/sb_1/promote", `{"token":"tok","template":"app:v1","labels":{}}`},
		{"/v1/sandboxes/sb_1/checkpoint", `{"token":"tok","nam":"step-1"}`},
		{"/v1/checkpoints/ck_0011223344556677/claim", `{"no_redirec":true}`},
		{"/v1/sandboxes/sb_1/preview", `{"token":"tok","port":8080,"ttl":300}`},
		{"/v1/sandboxes/sb_1/renew", `{"ttl_second":60}`},
	} {
		code, body := bodyOf(t, http.MethodPost, ts.URL+tt.path, "tok", tt.body)
		if code != http.StatusBadRequest || !strings.Contains(string(body), "invalid request body") {
			t.Errorf("%s %s: status %d body %s, want 400 invalid request body", tt.path, tt.body, code, body)
		}
	}
}

func TestRenewRejectsWrongToken(t *testing.T) {
	mgr := &fakeManager{renew: func(string, string, time.Duration) (time.Time, error) {
		return time.Time{}, pool.ErrUnknownSandbox
	}}
	ts := newTestServer(t, "", mgr, nil)

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/renew", "wrong", `{"ttl_seconds":60}`); code != http.StatusNotFound {
		t.Errorf("status %d, want 404", code)
	}
}

func TestInfoReportsTheNodeAdvertiseAddr(t *testing.T) {
	ts := newTestServer(t, "sekret", &fakeManager{}, nil)

	_, info := replyOf[InfoResponse](t, http.MethodGet, ts.URL+"/v1/info", "sekret", "")
	if info.AdvertiseAddr != "node:7777" {
		t.Errorf("advertise_addr = %q, want node:7777", info.AdvertiseAddr)
	}
}

func TestInfoListsThePromotedTemplatesOnTheWire(t *testing.T) {
	created := time.Date(2026, 9, 28, 1, 2, 3, 0, time.UTC)
	mgr := &fakeManager{infoTemplates: []pool.TemplateInfo{
		{Key: types.PoolKey{Template: "app:v1", Net: types.NetNone, Size: types.SizeSmall}, ContentDigest: "sha256:aa", CreatedAt: created, CPUCount: 1, MemTotalBytes: 512 << 20},
		{Key: types.PoolKey{Template: "app:v2", Net: types.NetNone, Size: types.SizeMedium}, ContentDigest: "sha256:bb", Tenant: "acme", CreatedAt: created, CPUCount: 2, MemTotalBytes: 1 << 30},
	}}
	ts := newTestServer(t, "sekret", mgr, nil)

	_, body := bodyOf(t, http.MethodGet, ts.URL+"/v1/info", "sekret", "")
	want := `"templates":[{"key":{"template":"app:v1","net":"none","size":"small"},"content_digest":"sha256:aa","cpu_count":1,"mem_total_bytes":536870912,"created_at":"2026-09-28T01:02:03Z"},` +
		`{"key":{"template":"app:v2","net":"none","size":"medium"},"content_digest":"sha256:bb","tenant":"acme","cpu_count":2,"mem_total_bytes":1073741824,"created_at":"2026-09-28T01:02:03Z"}]`
	if !strings.Contains(string(body), want) {
		t.Errorf("info body %s, want it to carry %s", body, want)
	}
}

func TestSetTemplateLabelsReplacesTheMapForRootOrTheTenant(t *testing.T) {
	mgr := &fakeManager{}
	ts := newTenantTestServer(t, "root", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	put := func(t *testing.T, query, token, body string) int {
		t.Helper()
		return statusOf(t, http.MethodPut, ts.URL+"/v1/templates/labels?"+query, token, body)
	}

	if code := put(t, "template=app:v1&size=medium", "root", `{"labels":{"v1":"sha256:aa"}}`); code != http.StatusNoContent {
		t.Fatalf("root set: %d, want 204", code)
	}
	if code := put(t, "template=app:v1", "acme-tok", `{"labels":{}}`); code != http.StatusNoContent {
		t.Fatalf("tenant clear: %d, want 204", code)
	}
	want := []string{`app:v1 medium map[v1:sha256:aa] ""`, `app:v1 small map[] "acme"`}
	if !slices.Equal(mgr.labeled, want) {
		t.Errorf("SetTemplateLabels calls %q, want %q", mgr.labeled, want)
	}
	if code := put(t, "template=app:v1", "root", `{"labels":{"a=b":"x"}}`); code != http.StatusBadRequest {
		t.Errorf("a key with '=': %d, want 400", code)
	}
	if code := put(t, "template=app:v1", "root", `{"tags":{}}`); code != http.StatusBadRequest {
		t.Errorf("an unknown field: %d, want 400", code)
	}
	for err, want := range map[error]int{pool.ErrUnknownTemplate: http.StatusNotFound, pool.ErrPooledTemplate: http.StatusConflict} {
		mgr.labelErr = err
		if code := put(t, "template=app:v1", "root", `{"labels":{}}`); code != want {
			t.Errorf("%v: %d, want %d", err, code, want)
		}
	}
	if code := put(t, "template=app:v1", "nope", `{"labels":{}}`); code != http.StatusUnauthorized {
		t.Errorf("bad token: %d, want 401", code)
	}
}

func TestEnvVerbsForRootOrTheTenant(t *testing.T) {
	mgr := &fakeManager{env: types.Env{"G": {Value: "g"}, "H": {Guest: new(false)}}}
	ts := newTenantTestServer(t, "root", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	call := func(t *testing.T, method, token, body string) (int, string) {
		t.Helper()
		resp := doReq(t, method, ts.URL+"/v1/sandboxes/sb_1/env", token, body)
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}

	if code, _ := call(t, http.MethodPut, "root", `{"env":{"GW":{"value":"Bearer a","guest":false},"G":{"value":"g"}}}`); code != http.StatusNoContent {
		t.Fatalf("root set: %d, want 204", code)
	}
	if code, _ := call(t, http.MethodPut, "acme-tok", `{"env":{}}`); code != http.StatusNoContent {
		t.Fatalf("tenant clear: %d, want 204", code)
	}
	want := []string{`sb_1 2 ""`, `sb_1 0 "acme"`}
	if !slices.Equal(mgr.envSet, want) {
		t.Errorf("SetEnv calls %q, want %q", mgr.envSet, want)
	}
	code, body := call(t, http.MethodGet, "acme-tok", "")
	var read SandboxEnv
	if err := json.Unmarshal([]byte(body), &read); code != http.StatusOK || err != nil || !read.Env.Equal(mgr.env) || mgr.gotTenant != "acme" {
		t.Errorf("read: %d %s as %q", code, body, mgr.gotTenant)
	}
	for body, want := range map[string]int{
		`{"vars":{}}`:                                              http.StatusBadRequest,
		`{"env":{"A-B":{"value":"x"}}}`:                            http.StatusBadRequest,
		`{"env":{"A":{"value":"a\nb"}}}`:                           http.StatusBadRequest,
		`{"env":{"A":{"value":"a","x":1}}}`:                        http.StatusBadRequest,
		`{"env":{"H":{"value":"","guest":false}}}`:                 http.StatusBadRequest,
		`{"env":{"H":{"value":"h","guest":false,"missing":true}}}`: http.StatusBadRequest,
	} {
		if code, _ := call(t, http.MethodPut, "root", body); code != want {
			t.Errorf("%s: %d, want %d", body, code, want)
		}
	}
	for err, want := range map[error]int{pool.ErrPaused: http.StatusConflict, pool.ErrUnknownSandbox: http.StatusNotFound} {
		mgr.envErr = err
		if code, _ := call(t, http.MethodPut, "root", `{"env":{}}`); code != want {
			t.Errorf("%v: %d, want %d", err, code, want)
		}
	}
	if code, _ := call(t, http.MethodPut, "sb-token", `{"env":{}}`); code != http.StatusUnauthorized {
		t.Errorf("a sandbox token: %d, want 401", code)
	}
}

func TestEnvPatchMergesForRootOrTheTenantAndRefusesBadBodies(t *testing.T) {
	mgr := &fakeManager{}
	ts := newTenantTestServer(t, "root", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	call := func(t *testing.T, token, body string) int {
		t.Helper()
		return statusOf(t, http.MethodPatch, ts.URL+"/v1/sandboxes/sb_1/env", token, body)
	}

	if code := call(t, "root", `{"env":{"GW":{"value":"Bearer a","guest":false},"OLD":null}}`); code != http.StatusNoContent {
		t.Fatalf("root patch: %d, want 204", code)
	}
	if gw := mgr.gotPatch["GW"]; gw == nil || gw.Value != "Bearer a" || gw.InGuest() || mgr.gotPatch["OLD"] != nil || len(mgr.gotPatch) != 2 {
		t.Errorf("manager saw %v", mgr.gotPatch)
	}
	if code := call(t, "acme-tok", `{"env":{"M":{"value":"x"}}}`); code != http.StatusNoContent {
		t.Fatalf("tenant patch: %d, want 204", code)
	}
	if want := []string{`sb_1 [GW OLD] ""`, `sb_1 [M] "acme"`}; !slices.Equal(mgr.envPatched, want) {
		t.Errorf("PatchEnv calls %q, want %q", mgr.envPatched, want)
	}
	for body, want := range map[string]int{
		`{"vars":{}}`:                                              http.StatusBadRequest,
		`{"env":{"A-B":null}}`:                                     http.StatusBadRequest,
		`{"env":{"A":{"value":"a\nb"}}}`:                           http.StatusBadRequest,
		`{"env":{"A":{"value":"a","x":1}}}`:                        http.StatusBadRequest,
		`{"env":{"A":{"value":"s","guest":null}}}`:                 http.StatusBadRequest,
		`{"env":{"H":{"value":"","guest":false}}}`:                 http.StatusBadRequest,
		`{"env":{"H":{"value":"h","guest":false,"missing":true}}}`: http.StatusBadRequest,
	} {
		if code := call(t, "root", body); code != want {
			t.Errorf("%s: %d, want %d", body, code, want)
		}
	}
	if len(mgr.envPatched) != 2 {
		t.Errorf("refused bodies reached the manager: %q", mgr.envPatched)
	}
	for err, want := range map[error]int{pool.ErrPaused: http.StatusConflict, pool.ErrUnknownSandbox: http.StatusNotFound, pool.ErrBadEnv: http.StatusBadRequest} {
		mgr.envErr = err
		if code := call(t, "root", `{"env":{}}`); code != want {
			t.Errorf("%v: %d, want %d", err, code, want)
		}
	}
	if code := call(t, "sb-token", `{"env":{}}`); code != http.StatusUnauthorized {
		t.Errorf("a sandbox token: %d, want 401", code)
	}
}

func TestClaimRefusesAnAmbiguousHostOnlyFlag(t *testing.T) {
	for _, entry := range []string{`{"value":"s","guset":false}`, `{"value":"s","host_only":true}`, `{"value":"s","guest":null}`} {
		for _, path := range []string{"/v1/claim", "/v1/checkpoints/ck_00000000000000aa/claim"} {
			mgr := &fakeManager{claimCheckpoint: func(string) (*types.Sandbox, error) { return &types.Sandbox{ID: "sb_1"}, nil }}
			ts := newTestServer(t, "sekret", mgr, nil)
			if code := statusOf(t, http.MethodPost, ts.URL+path, "sekret", `{"template":"rt:24.04","env":{"KEY":`+entry+`}}`); code != http.StatusBadRequest || mgr.warmCalls+mgr.provisionCalls != 0 || mgr.gotEnv != nil {
				t.Errorf("%s %s: %d, manager called %d times, want 400 and none", path, entry, code, mgr.warmCalls+mgr.provisionCalls)
			}
		}
	}
}

func TestTheAPITokenGatesEveryRouteButHealthz(t *testing.T) {
	ts := newTestServer(t, "sekret", &fakeManager{}, nil)

	tests := []struct {
		name   string
		path   string
		method string
		auth   string
		want   int
	}{
		{"claim no token", "/v1/claim", http.MethodPost, "", http.StatusUnauthorized},
		{"claim wrong token", "/v1/claim", http.MethodPost, "nope", http.StatusUnauthorized},
		{"claim right token", "/v1/claim", http.MethodPost, "sekret", http.StatusOK},
		{"volumes no token", "/v1/volumes", http.MethodGet, "", http.StatusUnauthorized},
		{"volumes right token", "/v1/volumes", http.MethodGet, "sekret", http.StatusOK},
		{"sandboxes no token", "/v1/sandboxes", http.MethodGet, "", http.StatusUnauthorized},
		{"sandboxes right token", "/v1/sandboxes", http.MethodGet, "sekret", http.StatusOK},
		{"info no token", "/v1/info", http.MethodGet, "", http.StatusUnauthorized},
		{"info right token", "/v1/info", http.MethodGet, "sekret", http.StatusOK},
		{"put pools no token", "/v1/pools", http.MethodPut, "", http.StatusUnauthorized},
		{"put pools right token", "/v1/pools", http.MethodPut, "sekret", http.StatusOK},
		{"healthz open", "/healthz", http.MethodGet, "", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body string
			switch tt.method {
			case http.MethodPost:
				body = `{"template":"rt:24.04"}`
			case http.MethodPut:
				body = `{"pools":[{"template":"rt:24.04","net":"none","size":"small","warm":1}]}`
			}
			if got := statusOf(t, tt.method, ts.URL+tt.path, tt.auth, body); got != tt.want {
				t.Errorf("status %d, want %d", got, tt.want)
			}
		})
	}
}

func TestVolumeCatalogReturnsScopedFleetProjection(t *testing.T) {
	mgr := &fakeManager{volumeCatalog: func(tenant string, holders map[string]int) []types.VolumeInfo {
		if tenant != "acme" {
			t.Errorf("tenant = %q, want acme", tenant)
		}
		if holders["imagenet"] != 3 {
			t.Errorf("imagenet holders = %d, want 3", holders["imagenet"])
		}
		return []types.VolumeInfo{{
			Name: "imagenet", DefaultMount: "/volumes/imagenet", SizeBytes: 42, Available: true, Nodes: 3,
		}}
	}}
	placer := &fakePlacer{volumeHolders: map[string]int{"imagenet": 3}}
	mgr.tenants = []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}
	ts := newMeshTestServer(t, "root", mgr, placer, nil)
	_, got := replyOf[VolumeListResponse](t, http.MethodGet, ts.URL+"/v1/volumes", "acme-tok", "")
	want := []types.VolumeInfo{{
		Name: "imagenet", DefaultMount: "/volumes/imagenet", SizeBytes: 42, Available: true, Nodes: 3,
	}}
	if !slices.Equal(got.Volumes, want) {
		t.Errorf("volumes = %+v, want %+v", got.Volumes, want)
	}
}

func TestSandboxIndexReturnsScopedAppliedVolumes(t *testing.T) {
	mgr := &fakeManager{sandboxIndex: func(tenant, _ string) []pool.SandboxSummary {
		if tenant != "acme" {
			t.Errorf("tenant = %q, want acme", tenant)
		}
		return []pool.SandboxSummary{{
			ID: "sb_1", Volumes: []types.Volume{{Name: "imagenet", Mount: "/datasets/imagenet"}},
		}}
	}}
	ts := newTenantTestServer(t, "root", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	_, got := replyOf[SandboxListResponse](t, http.MethodGet, ts.URL+"/v1/sandboxes", "acme-tok", "")
	want := []types.Volume{{Name: "imagenet", Mount: "/datasets/imagenet"}}
	if len(got.Sandboxes) != 1 || got.Sandboxes[0].ID != "sb_1" || !slices.Equal(got.Sandboxes[0].Volumes, want) {
		t.Errorf("sandboxes = %+v, want sb_1 with %+v", got.Sandboxes, want)
	}
}

func TestSandboxesReportClaimedAt(t *testing.T) {
	claimed := time.Date(2026, 9, 23, 1, 2, 3, 0, time.UTC)
	mgr := &fakeManager{sandboxIndex: func(string, string) []pool.SandboxSummary {
		return []pool.SandboxSummary{{ID: "sb_1", ClaimedAt: claimed}}
	}}
	ts := newTenantTestServer(t, "root", nil, mgr, nil)
	_, got := replyOf[SandboxListResponse](t, http.MethodGet, ts.URL+"/v1/sandboxes", "root", "")
	if len(got.Sandboxes) != 1 || !got.Sandboxes[0].ClaimedAt.Equal(claimed) {
		t.Errorf("sandboxes = %+v, want claimed_at %v", got.Sandboxes, claimed)
	}
}

func TestSandboxByIDCarriesTheTokenOnlyForTheRootCredential(t *testing.T) {
	mgr := &fakeManager{sandboxByID: func(string) (pool.SandboxSummary, bool) {
		return pool.SandboxSummary{ID: "sb_1", Token: "victim"}, true
	}}
	for _, tt := range []struct {
		name, apiToken, bearer, want string
		status                       int
		specs                        []tenants.TenantSpec
	}{
		{name: "open node", status: http.StatusOK},
		{name: "root", apiToken: "root", bearer: "root", want: "victim", status: http.StatusOK},
		{name: "tenant", apiToken: "root", bearer: "acme-tok", status: http.StatusForbidden, specs: []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ts := newTenantTestServer(t, tt.apiToken, tt.specs, mgr, nil)
			code, got := replyOf[pool.SandboxSummary](t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1", tt.bearer, "")
			if code != tt.status || got.Token != tt.want {
				t.Errorf("status %d token %q, want %d and %q", code, got.Token, tt.status, tt.want)
			}
		})
	}
}

func TestSandboxesNarrowToAClaimRef(t *testing.T) {
	for _, tt := range []struct {
		path string
		want string
	}{
		{"/v1/sandboxes?claim_ref=team-a%2Fdemo", "team-a/demo"},
		{"/v1/sandboxes", ""},
	} {
		t.Run(tt.path, func(t *testing.T) {
			got := "unset"
			mgr := &fakeManager{sandboxIndex: func(_, claimRef string) []pool.SandboxSummary {
				got = claimRef
				return nil
			}}
			ts := newTenantTestServer(t, "root", nil, mgr, nil)
			if code := statusOf(t, http.MethodGet, ts.URL+tt.path, "root", ""); code != http.StatusOK || got != tt.want {
				t.Errorf("%s: status %d, manager saw claim_ref %q, want %q", tt.path, code, got, tt.want)
			}
		})
	}
}

func TestEachTokenReachesTheManagerAsItsTenantOrIsRefused(t *testing.T) {
	mgr := &fakeManager{tenantClaims: map[string]int{"acme": 2}}
	specs := []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}, {Name: "beta", Token: "beta-tok"}}
	ts := newTenantTestServer(t, "sekret", specs, mgr, nil)

	do := func(t *testing.T, method, path, auth string) *http.Response {
		t.Helper()
		var body string
		switch {
		case path == "/v1/claim":
			body = `{"template":"rt:24.04"}`
		case method == http.MethodPut:
			body = `{"pools":[]}`
		}
		return doReq(t, method, ts.URL+path, auth, body)
	}

	for _, tt := range []struct {
		name, method, path, auth string
		want                     int
		wantTenant               string
	}{
		{"root claims", http.MethodPost, "/v1/claim", "sekret", http.StatusOK, ""},
		{"tenant claims", http.MethodPost, "/v1/claim", "acme-tok", http.StatusOK, "acme"},
		{"second tenant resolves its own name", http.MethodPost, "/v1/claim", "beta-tok", http.StatusOK, "beta"},
		{"wrong token", http.MethodPost, "/v1/claim", "nope", http.StatusUnauthorized, ""},
		{"missing token", http.MethodPost, "/v1/claim", "", http.StatusUnauthorized, ""},
		{"tenant lists own checkpoints", http.MethodGet, "/v1/checkpoints", "acme-tok", http.StatusOK, "acme"},
		{"root lists all checkpoints", http.MethodGet, "/v1/checkpoints", "sekret", http.StatusOK, ""},
		{"tenant lists visible volumes", http.MethodGet, "/v1/volumes", "acme-tok", http.StatusOK, "acme"},
		{"root lists all volumes", http.MethodGet, "/v1/volumes", "sekret", http.StatusOK, ""},
		{"tenant lists own sandboxes", http.MethodGet, "/v1/sandboxes", "acme-tok", http.StatusOK, "acme"},
		{"root lists all sandboxes", http.MethodGet, "/v1/sandboxes", "sekret", http.StatusOK, ""},
		{"wrong token on info stays 401", http.MethodGet, "/v1/info", "nope", http.StatusUnauthorized, ""},
		{"root reads info", http.MethodGet, "/v1/info", "sekret", http.StatusOK, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr.gotTenant = "unset"
			resp := do(t, tt.method, tt.path, tt.auth)
			defer resp.Body.Close()
			if resp.StatusCode != tt.want {
				t.Errorf("status %d, want %d", resp.StatusCode, tt.want)
			}
			reachedManager := resp.StatusCode == http.StatusOK && slices.Contains(
				[]string{"/v1/claim", "/v1/checkpoints", "/v1/volumes", "/v1/sandboxes"}, tt.path)
			if reachedManager && mgr.gotTenant != tt.wantTenant {
				t.Errorf("manager saw tenant %q, want %q", mgr.gotTenant, tt.wantTenant)
			}
		})
	}
}

func TestMetricsReportEachTenantsClaims(t *testing.T) {
	mgr := &fakeManager{tenantClaims: map[string]int{"acme": 2, "beta": 0}}
	ts := newTestServer(t, "", mgr, nil)

	body := scrapeMetrics(t, ts.URL)
	if !strings.Contains(body, `sandboxd_tenant_claims{tenant="acme"} 2`) ||
		!strings.Contains(body, `sandboxd_tenant_claims{tenant="beta"} 0`) {
		t.Errorf("tenant gauge missing:\n%s", body)
	}
}

func TestMetricsClaimHistogramIsCumulative(t *testing.T) {
	var latency pool.ClaimLatency
	latency.Counts[0], latency.Counts[1], latency.Counts[len(pool.ClaimBuckets)] = 2, 3, 1
	latency.Nanos = 1_500_000
	ts := newTestServer(t, "", &fakeManager{counters: pool.Counters{ClaimCloneLatency: latency}}, nil)

	body := scrapeMetrics(t, ts.URL)
	for _, want := range []string{
		"# TYPE sandboxd_claim_duration_seconds histogram\n",
		`sandboxd_claim_duration_seconds_bucket{tier="clone",le="0.0005"} 2` + "\n",
		`sandboxd_claim_duration_seconds_bucket{tier="clone",le="0.001"} 5` + "\n",
		`sandboxd_claim_duration_seconds_bucket{tier="clone",le="2.5"} 5` + "\n",
		`sandboxd_claim_duration_seconds_bucket{tier="clone",le="+Inf"} 6` + "\n",
		`sandboxd_claim_duration_seconds_sum{tier="clone"} 0.001500` + "\n",
		`sandboxd_claim_duration_seconds_count{tier="clone"} 6` + "\n",
		`sandboxd_claim_duration_seconds_count{tier="warm"} 0` + "\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in:\n%s", want, body)
		}
	}
}

func TestClaimRedirectsAreCounted(t *testing.T) {
	sandbox := func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
		return &types.Sandbox{ID: "sb_local", Token: "tok"}, nil
	}
	for _, tt := range []struct {
		name   string
		body   string
		mgr    *fakeManager
		placer *fakePlacer
		want   string
	}{
		{"warm miss with a peer", `{"template":"rt:24.04"}`, &fakeManager{claim: sandbox}, &fakePlacer{addrs: []string{"peer:7777"}}, "1"},
		{"warm miss served here", `{"template":"rt:24.04"}`, &fakeManager{claim: sandbox}, &fakePlacer{}, "0"},
		{
			"over quota with a peer", `{"template":"rt:24.04"}`,
			&fakeManager{warmClaim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) { return nil, pool.ErrQuota }},
			&fakePlacer{addrs: []string{"peer:7777"}}, "1",
		},
		{
			"volume warm miss with a peer", `{"template":"rt:24.04","volumes":[{"name":"imagenet"}]}`,
			&fakeManager{claim: sandbox}, &fakePlacer{volumeCandidates: []string{"peer:7777"}}, "1",
		},
		{
			"volume this node does not hold", `{"template":"rt:24.04","volumes":[{"name":"imagenet"}]}`,
			&fakeManager{claim: sandbox, hasGolden: true, volumePlacement: func(types.PoolKey, string, []string) (bool, error) { return false, nil }},
			&fakePlacer{volumeOwners: []string{"peer:7777"}}, "1",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ts := newMeshTestServer(t, "", tt.mgr, tt.placer, nil)
			if code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", "", tt.body); code != http.StatusOK {
				t.Fatalf("claim status %d, want 200", code)
			}
			if want, raw := "sandboxd_claim_redirects_total "+tt.want+"\n", scrapeMetrics(t, ts.URL); !strings.Contains(raw, want) {
				t.Errorf("missing %q in:\n%s", want, raw)
			}
		})
	}
}

func TestCheckpointClaimRedirectsAreCounted(t *testing.T) {
	ts := newProberTestServer(t, "", &fakeManager{}, &fakeProber{owners: []string{"peer:7777"}})
	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/checkpoints/ck_0011223344556677/claim", "", `{}`); code != http.StatusOK {
		t.Fatalf("claim status %d, want 200 with a redirect", code)
	}
	if want, raw := "sandboxd_claim_redirects_total 1\n", scrapeMetrics(t, ts.URL); !strings.Contains(raw, want) {
		t.Errorf("missing %q in:\n%s", want, raw)
	}
}

func TestPutPoolsRejectsUnknownFields(t *testing.T) {
	ts := newTestServer(t, "sekret", &fakeManager{}, nil)
	if code := statusOf(t, http.MethodPut, ts.URL+"/v1/pools", "sekret", `{"pools":[{"template":"rt:24.04","net":"none","size":"small","egres":{"allow":[]}}]}`); code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", code)
	}
}

func TestInstanceMetadataStoresARootDocumentVerbatimAndMapsFailures(t *testing.T) {
	var got []byte
	var fail error
	mgr := &fakeManager{setInstanceMetadata: func(id string, doc []byte) error {
		if id != "sb_1" {
			return pool.ErrUnknownSandbox
		}
		got = doc
		return fail
	}}
	ts := newTenantTestServer(t, "sekret", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	put := func(t *testing.T, token, id, body string) int {
		t.Helper()
		return statusOf(t, http.MethodPut, ts.URL+"/v1/sandboxes/"+id+"/instance-metadata", token, body)
	}
	valid := `{"region": "local", "tags": ["a", "b"]}`
	if code := put(t, "sekret", "sb_1", valid); code != http.StatusNoContent {
		t.Fatalf("status %d, want 204", code)
	}
	if string(got) != valid {
		t.Errorf("manager got %s, want the body verbatim", got)
	}
	for _, tt := range []struct {
		name, token, id, body string
		want                  int
	}{
		{"tenant token", "acme-tok", "sb_1", valid, http.StatusForbidden},
		{"array", "sekret", "sb_1", `[1]`, http.StatusBadRequest},
		{"null", "sekret", "sb_1", `null`, http.StatusBadRequest},
		{"not JSON", "sekret", "sb_1", `{"a":`, http.StatusBadRequest},
		{"over 4 KiB", "sekret", "sb_1", `{"a":"` + strings.Repeat("x", 4<<10) + `"}`, http.StatusBadRequest},
		{"unknown sandbox", "sekret", "sb_2", valid, http.StatusNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if code := put(t, tt.token, tt.id, tt.body); code != tt.want {
				t.Errorf("%s: status %d, want %d", tt.name, code, tt.want)
			}
		})
	}
	for _, err := range []error{pool.ErrPaused, pool.ErrArchived, pool.ErrNoInstanceMetadata} {
		fail = err
		if code := put(t, "sekret", "sb_1", valid); code != http.StatusConflict {
			t.Errorf("%v: status %d, want 409", err, code)
		}
	}
}

func TestDrainSetsAndClearsDraining(t *testing.T) {
	mgr := &fakeManager{}
	ts := newTestServer(t, "sekret", mgr, nil)
	for _, tt := range []struct {
		method   string
		draining bool
	}{
		{http.MethodPost, true},
		{http.MethodDelete, false},
	} {
		t.Run(tt.method, func(t *testing.T) {
			code, info := replyOf[InfoResponse](t, tt.method, ts.URL+"/v1/drain", "sekret", "")
			if code != http.StatusOK || info.Draining != tt.draining || mgr.draining != tt.draining {
				t.Fatalf("%s: status=%d draining=%v mgr=%v, want 200/%v", tt.method, code, info.Draining, mgr.draining, tt.draining)
			}
		})
	}
}

func TestCordonSetsAndClearsCordonedWithoutDraining(t *testing.T) {
	mgr := &fakeManager{}
	ts := newTestServer(t, "sekret", mgr, nil)
	for _, tt := range []struct {
		method   string
		cordoned bool
		metric   string
	}{
		{http.MethodPost, true, "sandboxd_cordoned 1\n"},
		{http.MethodDelete, false, "sandboxd_cordoned 0\n"},
	} {
		t.Run(tt.method, func(t *testing.T) {
			code, info := replyOf[InfoResponse](t, tt.method, ts.URL+"/v1/cordon", "sekret", "")
			if code != http.StatusOK || info.Cordoned != tt.cordoned || mgr.cordoned != tt.cordoned || info.Draining {
				t.Fatalf("%s: status=%d info=%+v mgr=%v, want 200/%v and no drain", tt.method, code, info, mgr.cordoned, tt.cordoned)
			}
			if _, body := bodyOf(t, http.MethodGet, ts.URL+"/metrics", "sekret", ""); !strings.Contains(string(body), tt.metric) {
				t.Errorf("%s: metrics miss %q", tt.method, tt.metric)
			}
		})
	}
}

func TestCordonPersistFailureAnswers500AndKeepsState(t *testing.T) {
	for _, tt := range []struct {
		method   string
		cordoned bool
	}{
		{http.MethodPost, false},
		{http.MethodDelete, true},
	} {
		t.Run(tt.method, func(t *testing.T) {
			mgr := &fakeManager{cordoned: tt.cordoned, cordonErr: errors.New("disk gone")}
			ts := newTestServer(t, "sekret", mgr, nil)
			if code := statusOf(t, tt.method, ts.URL+"/v1/cordon", "sekret", ""); code != http.StatusInternalServerError || mgr.cordoned != tt.cordoned {
				t.Errorf("%s: status %d cordoned=%v, want 500 and cordoned=%v", tt.method, code, mgr.cordoned, tt.cordoned)
			}
		})
	}
}

func TestDrainEvacuateStartsAnEvacuationAndReportsIt(t *testing.T) {
	mgr := &fakeManager{evacuateLeft: 2}
	ts := newTestServer(t, "", mgr, nil)
	statusOf(t, http.MethodPost, ts.URL+"/v1/drain", "", "")
	if mgr.evacuated {
		t.Fatal("a plain drain started an evacuation")
	}
	code, info := replyOf[InfoResponse](t, http.MethodPost, ts.URL+"/v1/drain?evacuate=1", "", "")
	if code != http.StatusOK || !mgr.evacuated || !info.Draining || info.Evacuating != 2 {
		t.Fatalf("status=%d evacuated=%v info=%+v, want 200, an evacuation and 2 left", code, mgr.evacuated, info)
	}
	body := scrapeMetrics(t, ts.URL)
	if want := "sandboxd_evacuating 2\n"; !strings.Contains(body, want) {
		t.Errorf("metrics miss %q:\n%s", want, body)
	}
}

func TestMetricsReportTheMemoryState(t *testing.T) {
	ts := newTestServer(t, "", &fakeManager{memoryLow: true, anonBytes: 1 << 40}, nil)
	body := scrapeMetrics(t, ts.URL)
	for _, want := range []string{"sandboxd_memory_low 1\n", "sandboxd_anon_bytes 1099511627776\n"} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics miss %q:\n%s", want, body)
		}
	}
}

func TestAnEvacuatingSandboxAnswersRetry(t *testing.T) {
	mgr := &fakeManager{socket: func(string, string) (string, error) { return "", pool.ErrEvacuating }}
	ts := newTestServer(t, "", mgr, nil)
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/exec", "tok", `{"argv":["true"]}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" {
		t.Errorf("exec on an evacuating sandbox: status %d Retry-After %q, want 503 with Retry-After", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func TestACallThatWaitedOnAReplacedRecordAnswersTheRetryTextAlone(t *testing.T) {
	mgr := &fakeManager{socket: func(id, _ string) (string, error) { return "", fmt.Errorf("wake %s: %w", id, pool.ErrReplaced) }}
	ts := newTestServer(t, "", mgr, nil)
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/exec", "tok", `{"argv":["true"]}`)
	defer resp.Body.Close()
	body := decodeJSON[map[string]string](t, resp.Body)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" || body["error"] != pool.ErrReplaced.Error() {
		t.Errorf("status %d Retry-After %q error %q, want 503 with Retry-After and %q", resp.StatusCode, resp.Header.Get("Retry-After"), body["error"], pool.ErrReplaced.Error())
	}
}

func TestPutPoolsUpdatesTargets(t *testing.T) {
	var got []config.PoolSpec
	mgr := &fakeManager{
		setPools: func(pools []config.PoolSpec) error {
			got = pools
			return nil
		},
		infoPools: []pool.PoolInfo{{
			Key:    types.PoolKey{Template: "rt:24.04", Net: types.NetNone, Size: types.SizeSmall},
			Target: 2,
			Warm:   1,
			Golden: true,
		}},
	}
	ts := newTestServer(t, "sekret", mgr, nil)

	resp := doReq(t, http.MethodPut, ts.URL+"/v1/pools", "sekret", `{"pools":[{"template":"rt:24.04","net":"none","size":"small","warm":2}]}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	if len(got) != 1 || got[0].Template != "rt:24.04" || got[0].Warm != 2 {
		t.Fatalf("SetPools got %+v", got)
	}
	out := decodeJSON[InfoResponse](t, resp.Body)
	if len(out.Pools) != 1 || out.Pools[0].Target != 2 || !out.Pools[0].Golden {
		t.Fatalf("info response %+v, want updated pool", out)
	}
}

func TestReleaseHibernateAndWakeMapEachOutcomeToItsStatus(t *testing.T) {
	verbs := []struct {
		name string
		hook func(f *fakeManager, h sandboxVerbFunc)
	}{
		{"release", func(f *fakeManager, h sandboxVerbFunc) { f.release = h }},
		{"hibernate", func(f *fakeManager, h sandboxVerbFunc) { f.hibernate = h }},
		{"wake", func(f *fakeManager, h sandboxVerbFunc) { f.wake = h }},
	}
	tests := []struct {
		name string
		auth string
		err  error
		want int
	}{
		{"ok", "tok", nil, http.StatusNoContent},
		{"unknown or bad token", "bad", pool.ErrUnknownSandbox, http.StatusNotFound},
		{"missing bearer", "", nil, http.StatusUnauthorized},
		{"engine failure", "tok", errors.New("engine failed"), http.StatusInternalServerError},
	}
	for _, v := range verbs {
		for _, tt := range tests {
			t.Run(v.name+"/"+tt.name, func(t *testing.T) {
				var gotID, gotToken string
				mgr := &fakeManager{}
				v.hook(mgr, func(id, token string) error {
					gotID, gotToken = id, token
					return tt.err
				})
				ts := newTestServer(t, "", mgr, nil)
				if got := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/"+v.name, tt.auth, ""); got != tt.want {
					t.Errorf("status %d, want %d", got, tt.want)
				}
				if tt.auth != "" && (gotID != "sb_1" || gotToken != tt.auth) {
					t.Errorf("%s called with (%q, %q), want (sb_1, %q)", v.name, gotID, gotToken, tt.auth)
				}
			})
		}
	}
}

func TestReleaseIsAnOperatorReleaseOnlyForTheRootToken(t *testing.T) {
	const rootTok, sbTok = "sekret", "sb-secret"
	specs := []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}
	tests := []struct {
		name        string
		auth        string
		wantOp      bool
		wantRelease bool
		wantToken   string
		releaseErr  error
		want        int
	}{
		{"root token releases by id", rootTok, true, false, "", nil, http.StatusNoContent},
		{"sandbox token releases self", sbTok, false, true, sbTok, nil, http.StatusNoContent},
		{"tenant token gets no operator release", "acme-tok", false, true, "acme-tok", pool.ErrUnknownSandbox, http.StatusNotFound},
		{"wrong token 404s", "nope", false, true, "nope", pool.ErrUnknownSandbox, http.StatusNotFound},
		{"missing bearer", "", false, false, "", nil, http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var opID, relID, relToken string
			var opCalled, relCalled bool
			mgr := &fakeManager{
				releaseOp: func(id string) error {
					opCalled, opID = true, id
					return nil
				},
				release: func(id, token string) error {
					relCalled, relID, relToken = true, id, token
					return tt.releaseErr
				},
			}
			ts := newTenantTestServer(t, rootTok, specs, mgr, nil)
			if got := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/release", tt.auth, ""); got != tt.want {
				t.Errorf("status %d, want %d", got, tt.want)
			}
			if opCalled != tt.wantOp {
				t.Errorf("operator release called=%v, want %v", opCalled, tt.wantOp)
			}
			if relCalled != tt.wantRelease {
				t.Errorf("Release called=%v, want %v", relCalled, tt.wantRelease)
			}
			if tt.wantOp && opID != "sb_1" {
				t.Errorf("operator release id=%q, want sb_1", opID)
			}
			if tt.wantRelease && (relID != "sb_1" || relToken != tt.wantToken) {
				t.Errorf("Release(%q, %q), want (sb_1, %q)", relID, relToken, tt.wantToken)
			}
		})
	}
}

func TestAgentMapsEachFailureToItsStatus(t *testing.T) {
	tests := []struct {
		name    string
		auth    string
		upgrade string
		sockErr error
		dialErr error
		want    int
	}{
		{"missing bearer", "", "silkd", nil, nil, http.StatusUnauthorized},
		{"unknown sandbox", "Bearer tok", "silkd", pool.ErrUnknownSandbox, nil, http.StatusNotFound},
		{"no upgrade header", "Bearer tok", "", nil, nil, http.StatusUpgradeRequired},
		{"guest unreachable", "Bearer tok", "silkd", nil, errors.New("connection refused"), http.StatusBadGateway},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{socket: func(string, string) (string, error) { return "/v/sock", tt.sockErr }}
			dialer := &fakeDialer{dial: func(context.Context, string) (net.Conn, error) {
				return nil, tt.dialErr
			}}
			ts := newTestServer(t, "", mgr, dialer)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/agent", nil)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			if tt.auth != "" {
				req.Header.Set("Authorization", tt.auth)
			}
			if tt.upgrade != "" {
				req.Header.Set("Upgrade", tt.upgrade)
				req.Header.Set("Connection", "Upgrade")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tt.want {
				t.Errorf("status %d, want %d", resp.StatusCode, tt.want)
			}
		})
	}
}

func TestAFailedSilkdDialIsNotedUnreachableEvenAfterTheCallerLeft(t *testing.T) {
	for _, tt := range []struct {
		name     string
		dialErr  error
		canceled bool
		noted    int
	}{
		{"guest answers", nil, false, 0},
		{"dial fails", errors.New("connection refused"), false, 1},
		{"dial fails after the caller left", context.Canceled, true, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{socket: func(string, string) (string, error) { return "/v/sock", nil }, unreachable: make(chan string, 1)}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dialer := &fakeDialer{dial: func(context.Context, string) (net.Conn, error) {
				if tt.canceled {
					cancel()
					return nil, ctx.Err()
				}
				if tt.dialErr != nil {
					return nil, tt.dialErr
				}
				guest, _ := net.Pipe()
				return guest, nil
			}}
			s := New("", "node:7777", mgr, dialer, nil, nil, nil, nil)
			guest, done, err := s.openGuest(ctx, "sb_1", pool.Cred{Token: "tok"}, mgr.WakeAgentSocket)
			if (err != nil) != (tt.dialErr != nil) {
				t.Fatalf("openGuest: %v, want an error only for a failed dial", err)
			}
			if err == nil {
				done()
				_ = guest.Close()
			}
			if len(mgr.unreachable) != tt.noted {
				t.Errorf("notes %d, want %d", len(mgr.unreachable), tt.noted)
			}
		})
	}
}

func TestBodyVerbsPassATenantsEmptyBodyTokenAsAnEmptyClaimToken(t *testing.T) {
	tests := []struct {
		name, bearer string
		want         pool.Cred
	}{
		{"a tenant", "acme-token", pool.Cred{}},
		{"a tenant with the claim token in the body", "acme-token", pool.Cred{Token: "tok"}},
		{"the root", "root", pool.Cred{Operator: true}},
	}
	for _, verb := range []string{"fork", "promote", "checkpoint"} {
		for _, tt := range tests {
			t.Run(verb+"/"+tt.name, func(t *testing.T) {
				mgr := &fakeManager{}
				ts := newTenantTestServer(t, "root", []tenants.TenantSpec{{Name: "acme", Token: "acme-token"}}, mgr, nil)
				body := "{}"
				if tt.want.Token != "" {
					body = `{"token":"` + tt.want.Token + `"}`
				}
				if code := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/"+verb, tt.bearer, body); code != http.StatusNotFound || mgr.gotCred != tt.want {
					t.Errorf("status %d cred %+v, want 404 with %+v", code, mgr.gotCred, tt.want)
				}
			})
		}
	}
}

func TestAgentRelayTakesTheRootOnlyAsAClaimToken(t *testing.T) {
	woke := make(chan string, 1)
	mgr := &fakeManager{socket: func(_, token string) (string, error) {
		woke <- token
		return "", pool.ErrUnknownSandbox
	}}
	ts := newTestServer(t, "root", mgr, nil)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/agent", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer root")
	req.Header.Set("Upgrade", "silkd")
	req.Header.Set("Connection", "Upgrade")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if got := await(t, woke, "the agent relay never asked for the socket"); resp.StatusCode != http.StatusNotFound || got != "root" {
		t.Errorf("status %d woke with %q, want 404 with the root as a claim token", resp.StatusCode, got)
	}
}

func TestForkAnswersOwnedChildrenAndMapsBadRequests(t *testing.T) {
	mgr := &fakeManager{fork: func(_, token string, count int, ttl time.Duration) ([]*types.Sandbox, error) {
		switch {
		case token != "tok":
			return nil, pool.ErrUnknownSandbox
		case count > 16:
			return nil, fmt.Errorf("%w: %d", pool.ErrBadCount, count)
		}
		children := make([]*types.Sandbox, count)
		for i := range children {
			children[i] = &types.Sandbox{ID: fmt.Sprintf("sb_c%d", i), Token: "ct", Deadline: time.Unix(42, 0).UTC()}
		}
		if ttl != time.Minute {
			t.Errorf("ttl %v, want 1m", ttl)
		}
		return children, nil
	}}

	ts := newTestServer(t, "sekret", mgr, nil)

	post := func(t *testing.T, auth, body string) *http.Response {
		t.Helper()
		return postJSON(t, ts.URL+"/v1/sandboxes/sb_1/fork", auth, body)
	}

	resp := post(t, "sekret", `{"token":"tok","count":2,"ttl_seconds":60}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	fr := decodeJSON[ForkResponse](t, resp.Body)
	if len(fr.Children) != 2 || fr.Children[0].ID != "sb_c0" || fr.Children[0].OwnerAddr != "node:7777" {
		t.Errorf("children %+v, want two with this node as owner", fr.Children)
	}

	for _, tt := range []struct {
		name, auth, body string
		want             int
	}{
		{"bad count", "sekret", `{"token":"tok","count":17,"ttl_seconds":60}`, http.StatusBadRequest},
		{"bad body", "sekret", `{oops`, http.StatusBadRequest},
		{"unknown or bad sandbox token", "sekret", `{"token":"bad","count":1}`, http.StatusNotFound},
		{"missing api token", "", `{"token":"tok","count":1}`, http.StatusUnauthorized},
		{"sandbox token is no api token", "tok", `{"token":"tok","count":1}`, http.StatusUnauthorized},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := post(t, tt.auth, tt.body)
			defer resp.Body.Close()
			if resp.StatusCode != tt.want {
				t.Errorf("status %d, want %d", resp.StatusCode, tt.want)
			}
		})
	}
}

func TestPromoteAndDeleteTemplateMapEachOutcomeToItsStatus(t *testing.T) {
	var gotKey types.PoolKey
	mgr := &fakeManager{
		promoteContentDigest: "sha256:promoted-digest",
		promote: func(_, token, template string) error {
			switch {
			case token != "tok":
				return pool.ErrUnknownSandbox
			case template == "_bad":
				return fmt.Errorf("%w: bad template", pool.ErrBadKey)
			case template == "pooled":
				return pool.ErrPooledTemplate
			}
			return nil
		},
		deleteGolden: func(key types.PoolKey) error {
			gotKey = key
			if key.Template == "nope" {
				return pool.ErrUnknownTemplate
			}
			return nil
		},
	}
	ts := newTestServer(t, "sekret", mgr, nil)

	promote := func(t *testing.T, auth, body string) (int, PromoteResponse) {
		t.Helper()
		resp := postJSON(t, ts.URL+"/v1/sandboxes/sb_1/promote", auth, body)
		defer resp.Body.Close()
		var result PromoteResponse
		if resp.StatusCode == http.StatusOK {
			result = decodeJSON[PromoteResponse](t, resp.Body)
		}
		return resp.StatusCode, result
	}
	for _, tt := range []struct {
		name, auth, body string
		want             int
	}{
		{"ok", "sekret", `{"token":"tok","template":"tpl:x"}`, http.StatusOK},
		{"bad name", "sekret", `{"token":"tok","template":"_bad"}`, http.StatusBadRequest},
		{"pooled", "sekret", `{"token":"tok","template":"pooled"}`, http.StatusConflict},
		{"bad sandbox token", "sekret", `{"token":"bad","template":"tpl:x"}`, http.StatusNotFound},
		{"missing api token", "", `{"token":"tok","template":"tpl:x"}`, http.StatusUnauthorized},
	} {
		t.Run("promote/"+tt.name, func(t *testing.T) {
			got, result := promote(t, tt.auth, tt.body)
			if got != tt.want {
				t.Errorf("status %d, want %d", got, tt.want)
			}
			if got == http.StatusOK && result.ContentDigest != "sha256:promoted-digest" {
				t.Errorf("content digest %q, want sha256:promoted-digest", result.ContentDigest)
			}
		})
	}

	del := func(auth, query string) int {
		return statusOf(t, http.MethodDelete, ts.URL+"/v1/templates?"+query, auth, "")
	}
	if got := del("sekret", "template=tpl:x&net=none&size=small"); got != http.StatusNoContent {
		t.Errorf("delete status %d, want 204", got)
	}
	want := types.PoolKey{Template: "tpl:x", Net: types.NetNone, Size: types.SizeSmall}
	if gotKey != want {
		t.Errorf("delete key %+v, want %+v (claim defaults applied)", gotKey, want)
	}
	if got := del("sekret", "template=nope"); got != http.StatusNotFound {
		t.Errorf("unknown delete status %d, want 404", got)
	}

	if got := del("", "template=tpl:x"); got != http.StatusUnauthorized {
		t.Errorf("unauthenticated delete status %d, want 401", got)
	}
}

func TestCheckpointCanBeTakenClaimedAndDeleted(t *testing.T) {
	mgr := &fakeManager{
		checkpoint: func(id, token, name string) (types.Checkpoint, error) {
			if id != "sb_1" || token != "tok" {
				return types.Checkpoint{}, pool.ErrUnknownSandbox
			}
			return types.Checkpoint{ID: "ck_0011223344556677", Name: name, SandboxID: id}, nil
		},
		claimCheckpoint: func(ckptID string) (*types.Sandbox, error) {
			if ckptID != "ck_0011223344556677" {
				return nil, pool.ErrUnknownCheckpoint
			}
			return &types.Sandbox{ID: "sb_branch", Token: "btok", FromCheckpoint: ckptID}, nil
		},
		deleteCheckpoint: func(ckptID string) error {
			if ckptID != "ck_0011223344556677" {
				return pool.ErrUnknownCheckpoint
			}
			return nil
		},
	}
	ts := newTestServer(t, "api", mgr, &fakeDialer{})

	resp := postJSON(t, ts.URL+"/v1/sandboxes/sb_1/checkpoint", "api", `{"token":"tok","name":"step-1"}`)
	defer resp.Body.Close()
	var cr CheckpointResponse
	if err := json.UnmarshalRead(resp.Body, &cr); err != nil || cr.Checkpoint.ID != "ck_0011223344556677" {
		t.Fatalf("checkpoint: status %d, %+v, %v", resp.StatusCode, cr, err)
	}
	if cr.Checkpoint.Name != "step-1" {
		t.Errorf("name %q, want step-1", cr.Checkpoint.Name)
	}

	resp2 := postJSON(t, ts.URL+"/v1/checkpoints/"+cr.Checkpoint.ID+"/claim", "api", `{}`)
	defer resp2.Body.Close()
	var claim ClaimResponse
	if err := json.UnmarshalRead(resp2.Body, &claim); err != nil || claim.ID != "sb_branch" {
		t.Fatalf("claim from checkpoint: status %d, %+v, %v", resp2.StatusCode, claim, err)
	}

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/checkpoints/ck_ffffffffffffffff/claim", "api", `{}`); code != http.StatusNotFound {
		t.Errorf("unknown checkpoint claim: status %d, want 404", code)
	}

	if code := statusOf(t, http.MethodDelete, ts.URL+"/v1/checkpoints/"+cr.Checkpoint.ID, "api", ""); code != http.StatusNoContent {
		t.Errorf("delete checkpoint: status %d, want 204", code)
	}
}

func TestDeleteCheckpointStaysLocalOnlyWithNoForward(t *testing.T) {
	mgr := &fakeManager{deleteCheckpoint: func(string) error { return nil }}
	ts := newTestServer(t, "api", mgr, &fakeDialer{})

	del := func(path string) int {
		return statusOf(t, http.MethodDelete, ts.URL+path, "api", "")
	}

	if got := del("/v1/checkpoints/ck_0011223344556677"); got != http.StatusNoContent {
		t.Fatalf("delete: status %d, want 204", got)
	}
	if mgr.gotNoForward {
		t.Error("gotNoForward = true without the query param")
	}
	if got := del("/v1/checkpoints/ck_0011223344556677?no_forward=1"); got != http.StatusNoContent {
		t.Fatalf("delete with no_forward: status %d, want 204", got)
	}
	if !mgr.gotNoForward {
		t.Error("gotNoForward = false with no_forward=1 set")
	}
}

func TestDeleteCheckpointForgetsProbeCache(t *testing.T) {
	prober := &fakeProber{}

	t.Run("original delete", func(t *testing.T) {
		prober.forgotten = nil
		mgr := &fakeManager{deleteCheckpoint: func(string) error { return nil }}
		ts := newProberTestServer(t, "api", mgr, prober)
		statusOf(t, http.MethodDelete, ts.URL+"/v1/checkpoints/ck_0011223344556677", "api", "")
		if !slices.Equal(prober.forgotten, []string{"ck_0011223344556677"}) {
			t.Errorf("forgotten = %v, want [ck_0011223344556677]", prober.forgotten)
		}
	})

	t.Run("forwarded delete finding nothing locally", func(t *testing.T) {
		prober.forgotten = nil
		mgr := &fakeManager{deleteCheckpoint: func(string) error { return pool.ErrUnknownCheckpoint }}
		ts := newProberTestServer(t, "api", mgr, prober)
		statusOf(t, http.MethodDelete, ts.URL+"/v1/checkpoints/ck_0011223344556677?no_forward=1", "api", "")
		if !slices.Equal(prober.forgotten, []string{"ck_0011223344556677"}) {
			t.Errorf("forgotten = %v, want [ck_0011223344556677] even though nothing was held locally", prober.forgotten)
		}
	})
}

func TestClaimRedirectsOnWarmMiss(t *testing.T) {
	provisioned := false
	mgr := &fakeManager{claim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
		provisioned = true
		return &types.Sandbox{ID: "sb_local"}, nil
	}}
	ts := newMeshTestServer(t, "", mgr, &fakePlacer{addrs: []string{"node-b:7777", "node-c:7777"}}, nil)

	_, cr := replyOf[ClaimResponse](t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"rt:24.04"}`)
	if !slices.Equal(cr.Redirect, []string{"node-b:7777", "node-c:7777"}) {
		t.Errorf("redirect %v, want [node-b:7777 node-c:7777]", cr.Redirect)
	}
	if cr.ID != "" {
		t.Errorf("redirect carried a sandbox id %q", cr.ID)
	}
	if provisioned {
		t.Error("provisioned locally despite an available peer")
	}
}

func TestClaimRedirectsToTemplateOwner(t *testing.T) {
	for _, tt := range []struct {
		name         string
		hasGolden    bool
		wantRedirect bool
	}{
		{"no local golden redirects", false, true},
		{"local golden provisions", true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			provisioned := false
			mgr := &fakeManager{
				hasGolden: tt.hasGolden,
				claim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
					provisioned = true
					return &types.Sandbox{ID: "sb_local", Token: "tok"}, nil
				},
			}
			ts := newMeshTestServer(t, "", mgr, &fakePlacer{owners: []string{"node-b:7777"}}, nil)

			_, cr := replyOf[ClaimResponse](t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"tpl"}`)
			gotRedirect := len(cr.Redirect) > 0
			if gotRedirect != tt.wantRedirect {
				t.Errorf("redirect %v, want redirect=%v", cr.Redirect, tt.wantRedirect)
			}
			if provisioned == tt.wantRedirect {
				t.Errorf("provisioned=%v with wantRedirect=%v", provisioned, tt.wantRedirect)
			}
		})
	}
}

func TestATemplateDigestGatesDeleteAndLabelWrites(t *testing.T) {
	mgr := &fakeManager{deleteGolden: func(types.PoolKey) error { return pool.ErrTemplateReplaced }}
	ts := newTestServer(t, "sekret", mgr, nil)

	if code := statusOf(t, http.MethodDelete, ts.URL+"/v1/templates?template=ns%2Fapp&digest=sha256%3Aold", "sekret", ""); code != http.StatusPreconditionFailed || mgr.gotDigest != "sha256:old" {
		t.Errorf("status=%d digest=%q, want 412 for a replaced generation and the digest passed through", code, mgr.gotDigest)
	}

	mgr.labelErr, mgr.gotDigest = pool.ErrTemplateReplaced, ""
	if code := statusOf(t, http.MethodPut, ts.URL+"/v1/templates/labels?template=ns%2Fapp&digest=sha256%3Aold", "sekret", `{"labels":{"v1":"sha256:new"}}`); code != http.StatusPreconditionFailed || mgr.gotDigest != "sha256:old" {
		t.Errorf("labels: status=%d digest=%q, want 412 for a replaced generation and the digest passed through", code, mgr.gotDigest)
	}
}

func TestDeleteTemplateRedirectsToOwner(t *testing.T) {
	mgr := &fakeManager{}
	ts := newMeshTestServer(t, "", mgr, &fakePlacer{owners: []string{"node-b:7777"}}, nil)

	resp := doReq(t, http.MethodDelete, ts.URL+"/v1/templates?template=tpl", "", "")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 redirect", resp.StatusCode)
	}
	cr := decodeJSON[ClaimResponse](t, resp.Body)
	if !slices.Equal(cr.Redirect, []string{"node-b:7777"}) {
		t.Errorf("redirect %v, want [node-b:7777]", cr.Redirect)
	}

	if got := statusOf(t, http.MethodDelete, ts.URL+"/v1/templates?template=tpl&no_redirect=1", "", ""); got != http.StatusNotFound {
		t.Errorf("status %d, want 404 with no_redirect despite known owners", got)
	}

	ts2 := newMeshTestServer(t, "", mgr, &fakePlacer{}, nil)
	if got := statusOf(t, http.MethodDelete, ts2.URL+"/v1/templates?template=tpl", "", ""); got != http.StatusNotFound {
		t.Errorf("status %d, want 404 when no owner known", got)
	}
}

func TestClaimProvisionsWhenNoCandidate(t *testing.T) {
	mgr := &fakeManager{claim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
		return &types.Sandbox{ID: "sb_local", Token: "tok"}, nil
	}}
	ts := newMeshTestServer(t, "", mgr, &fakePlacer{addrs: nil}, nil)

	_, cr := replyOf[ClaimResponse](t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"rt:24.04","claim_ref":"ns1/w1"}`)
	if cr.ID != "sb_local" || len(cr.Redirect) != 0 {
		t.Errorf("got %+v, want local sandbox", cr)
	}

	if mgr.gotClaimRef != "ns1/w1" {
		t.Errorf("claim_ref not threaded: got %q, want %q", mgr.gotClaimRef, "ns1/w1")
	}
}

func TestVolumeClaimUsesWarmBeforeRedirectOrProvision(t *testing.T) {
	wantVolumes := []types.Volume{{Name: "imagenet", Mount: "/volumes/imagenet"}}
	for _, tt := range []struct {
		name               string
		warmHit            bool
		volumeCandidates   []string
		wantID             string
		wantRedirect       []string
		wantProvisionCalls int
		wantCandidateCalls int
	}{
		{name: "local warm hit", warmHit: true, wantID: "sb_warm"},
		{
			name:             "warm miss redirects to volume-aware warm candidate",
			volumeCandidates: []string{"warm-volume:7777"}, wantRedirect: []string{"warm-volume:7777"},
			wantCandidateCalls: 1,
		},
		{
			name: "warm miss without candidate provisions locally", wantID: "sb_provisioned",
			wantProvisionCalls: 1, wantCandidateCalls: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{claim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
				return &types.Sandbox{ID: "sb_provisioned", Token: "tok", Volumes: slices.Clone(wantVolumes)}, nil
			}}
			if tt.warmHit {
				mgr.warmClaim = func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
					return &types.Sandbox{ID: "sb_warm", Token: "tok", Volumes: slices.Clone(wantVolumes)}, nil
				}
			}
			placer := &fakePlacer{
				addrs: []string{"wrong-general-candidate:7777"}, volumeCandidates: tt.volumeCandidates,
			}
			ts := newMeshTestServer(t, "", mgr, placer, nil)

			code, got := replyOf[ClaimResponse](t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"rt:24.04","volumes":[{"name":"imagenet"}]}`)
			if code != http.StatusOK || got.ID != tt.wantID || !slices.Equal(got.Redirect, tt.wantRedirect) {
				t.Errorf("status=%d response=%+v", code, got)
			}
			if tt.wantID != "" && !slices.Equal(got.Volumes, wantVolumes) {
				t.Errorf("volumes=%+v, want %+v", got.Volumes, wantVolumes)
			}
			if mgr.warmCalls != 1 || mgr.provisionCalls != tt.wantProvisionCalls ||
				!slices.Equal(mgr.gotWarmVolumes, wantVolumes) {
				t.Errorf("warm=%d warm volumes=%+v provision=%d", mgr.warmCalls, mgr.gotWarmVolumes, mgr.provisionCalls)
			}
			badCandidateNames := tt.wantCandidateCalls > 0 &&
				!slices.Equal(placer.volumeCandidateNames, []string{"imagenet"})
			if placer.candidateCalls != 0 || placer.volumeCandidateCalls != tt.wantCandidateCalls || badCandidateNames {
				t.Errorf("candidates=%d volume candidates=%d names=%v",
					placer.candidateCalls, placer.volumeCandidateCalls, placer.volumeCandidateNames)
			}
		})
	}
}

func TestVolumeClaimUsesVolumeAndTemplateIntersections(t *testing.T) {
	for _, tt := range []struct {
		name                string
		localVolumes        bool
		localPromoted       bool
		hasGolden           bool
		templateOwners      []string
		volumeOwners        []string
		templateVolumeOwner []string
		wantRedirect        string
		wantStatus          int
		wantVolumeCalls     int
		wantTemplateCalls   int
		wantWarmCalls       int
		wantCandidateCalls  int
		noRedirect          bool
		requirePromoted     bool
		wantPromoted        bool
	}{
		{
			name: "ordinary local volume warm-misses then provisions", localVolumes: true,
			wantStatus: http.StatusOK, wantWarmCalls: 1, wantCandidateCalls: 1,
		},
		{
			name: "configured golden with remote volume uses volume owner", hasGolden: true,
			volumeOwners: []string{"volume:7777"}, wantRedirect: "volume:7777",
			wantStatus: http.StatusOK, wantVolumeCalls: 1, wantCandidateCalls: 1,
		},
		{
			name:       "unknown fleet volume fails without provisioning",
			wantStatus: http.StatusBadRequest, wantVolumeCalls: 1, wantCandidateCalls: 1,
		},
		{
			name:         "redirect target resolves locally without another hop",
			volumeOwners: []string{"volume:7777"}, wantStatus: http.StatusBadRequest, noRedirect: true,
		},
		{
			name: "remote promoted template uses true intersection", localVolumes: true,
			templateOwners: []string{"template:7777"}, templateVolumeOwner: []string{"both:7777"},
			wantRedirect: "both:7777", wantStatus: http.StatusOK, wantTemplateCalls: 1, wantPromoted: true,
		},
		{
			name: "redirect target provisions the required promoted template", localVolumes: true,
			localPromoted: true, noRedirect: true, requirePromoted: true,
			wantStatus: http.StatusOK, wantPromoted: true,
		},
		{
			name:          "local promoted template with remote volume uses intersection",
			localPromoted: true, volumeOwners: []string{"volume-only:7777"},
			templateVolumeOwner: []string{"both:7777"}, wantRedirect: "both:7777",
			wantStatus: http.StatusOK, wantTemplateCalls: 1, wantPromoted: true,
		},
		{
			name:          "shared-store template falls back to a volume holder",
			localPromoted: true, volumeOwners: []string{"volume-only:7777"},
			wantRedirect: "volume-only:7777", wantStatus: http.StatusOK,
			wantVolumeCalls: 1, wantTemplateCalls: 1, wantPromoted: true,
		},
		{
			name:         "redirect target refuses missing promoted template before provisioning",
			localVolumes: true, noRedirect: true, requirePromoted: true,
			wantStatus: http.StatusNotFound, wantPromoted: true,
		},
		{
			name:          "promoted template refuses when no volume holder exists",
			localPromoted: true, wantStatus: http.StatusBadRequest,
			wantVolumeCalls: 1, wantTemplateCalls: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{
				hasGolden: tt.hasGolden, hasPromoted: tt.localPromoted,
				volumePlacement: func(types.PoolKey, string, []string) (bool, error) { return tt.localVolumes, nil },
			}
			placer := &fakePlacer{
				addrs: []string{"warm-peer:7777"}, owners: tt.templateOwners,
				volumeOwners: tt.volumeOwners, templateVolumeOwners: tt.templateVolumeOwner,
			}
			ts := newMeshTestServer(t, "", mgr, placer, nil)

			request := ClaimRequest{
				Template: "tpl", Volumes: []types.Volume{{Name: "imagenet"}},
				NoRedirect: tt.noRedirect, RequirePromoted: tt.requirePromoted,
			}
			body, err := json.Marshal(request)
			if err != nil {
				t.Fatalf("encode request: %v", err)
			}
			resp := postJSON(t, ts.URL+"/v1/claim", "", string(body))
			defer resp.Body.Close()
			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status=%d, want %d", resp.StatusCode, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusOK {
				assertVolumeClaimResponse(t, resp.Body, tt.wantRedirect, tt.wantPromoted)
			}
			wantProvision := 0
			if tt.wantStatus == http.StatusOK && tt.wantRedirect == "" {
				wantProvision = 1
			}
			if mgr.provisionCalls != wantProvision {
				t.Errorf("provision calls=%d, want %d", mgr.provisionCalls, wantProvision)
			}
			if mgr.gotRequirePromoted != (wantProvision == 1 && tt.wantPromoted) {
				t.Errorf("promoted provision=%v", mgr.gotRequirePromoted)
			}
			if mgr.warmCalls != tt.wantWarmCalls || placer.candidateCalls != 0 ||
				placer.volumeCandidateCalls != tt.wantCandidateCalls ||
				placer.volumeOwnerCalls != tt.wantVolumeCalls || placer.templateVolumeCalls != tt.wantTemplateCalls {
				t.Errorf("warm=%d candidates=%d volume candidates=%d volume owners=%d template-volume owners=%d",
					mgr.warmCalls, placer.candidateCalls, placer.volumeCandidateCalls,
					placer.volumeOwnerCalls, placer.templateVolumeCalls)
			}
		})
	}
}

func TestVolumeClaimKeepsPoolContentAgainstPeerTemplates(t *testing.T) {
	for _, tt := range []struct {
		name              string
		poolGolden        bool
		requirePromoted   bool
		claimErr          error
		wantStatus        int
		wantRedirect      string
		wantPromoted      bool
		wantProvisions    int
		wantWarmCalls     int
		wantTemplateCalls int
	}{
		{
			name: "pool golden outranks the peer's template", poolGolden: true,
			wantStatus: http.StatusOK, wantProvisions: 1, wantWarmCalls: 1,
		},
		{
			name:       "without a pool golden the peer's template still escalates",
			wantStatus: http.StatusOK, wantRedirect: "both:7777", wantPromoted: true,
			wantTemplateCalls: 1,
		},
		{
			name:       "caller-required promoted is refused, never served from the pool golden",
			poolGolden: true, requirePromoted: true, claimErr: pool.ErrUnknownTemplate,
			wantStatus: http.StatusNotFound, wantPromoted: true, wantProvisions: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{
				hasPoolGolden:   tt.poolGolden,
				volumePlacement: func(types.PoolKey, string, []string) (bool, error) { return true, nil },
			}
			if tt.claimErr != nil {
				mgr.claim = failClaim(tt.claimErr)
			}
			placer := &fakePlacer{owners: []string{"template:7777"}, templateVolumeOwners: []string{"both:7777"}}
			ts := newMeshTestServer(t, "", mgr, placer, nil)

			body, err := json.Marshal(ClaimRequest{
				Template: "tpl", Volumes: []types.Volume{{Name: "imagenet"}},
				RequirePromoted: tt.requirePromoted,
			})
			if err != nil {
				t.Fatalf("encode request: %v", err)
			}
			resp := postJSON(t, ts.URL+"/v1/claim", "", string(body))
			defer resp.Body.Close()

			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status=%d, want %d", resp.StatusCode, tt.wantStatus)
			}
			if tt.wantStatus == http.StatusOK {
				assertVolumeClaimResponse(t, resp.Body, tt.wantRedirect, tt.wantPromoted)
			}
			if mgr.provisionCalls != tt.wantProvisions || mgr.warmCalls != tt.wantWarmCalls {
				t.Errorf("provision=%d warm=%d, want %d/%d",
					mgr.provisionCalls, mgr.warmCalls, tt.wantProvisions, tt.wantWarmCalls)
			}
			if mgr.gotRequirePromoted != (tt.wantProvisions == 1 && tt.wantPromoted) {
				t.Errorf("promoted provision=%v, want %v", mgr.gotRequirePromoted, tt.wantPromoted)
			}
			if placer.templateOwnerCalls != tt.wantTemplateCalls || placer.templateVolumeCalls != tt.wantTemplateCalls {
				t.Errorf("template owner calls=%d template-volume calls=%d, want %d each",
					placer.templateOwnerCalls, placer.templateVolumeCalls, tt.wantTemplateCalls)
			}
		})
	}
}

func TestForeignTemplateGossipNeverEscalates(t *testing.T) {
	hash := ClaimRequest{Template: "tpl"}.Key().Hash()
	specs := []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}, {Name: "beta", Token: "beta-tok"}}
	for _, tt := range []struct {
		name, token   string
		volumes       []types.Volume
		wantRedirect  bool
		wantProvision int
	}{
		{"foreign volume claim cold-boots locally", "beta-tok", []types.Volume{{Name: "imagenet"}}, false, 1},
		{"owner volume claim escalates to its template", "acme-tok", []types.Volume{{Name: "imagenet"}}, true, 0},
		{"foreign plain claim stays local, no existence signal", "beta-tok", nil, false, 1},
		{"owner plain claim follows its template", "acme-tok", nil, true, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{
				volumePlacement: func(types.PoolKey, string, []string) (bool, error) { return true, nil },
			}
			placer := &fakePlacer{ownersByProbe: map[string][]string{
				types.TemplateGossipHash(hash, "acme"):                  {"peer:7777"},
				types.TemplateGossipHash(hash, types.TemplateRootScope): {"peer:7777"},
			}}
			mgr.tenants = specs
			ts := newMeshTestServer(t, "root-tok", mgr, placer, nil)

			body, _ := json.Marshal(ClaimRequest{Template: "tpl", Volumes: tt.volumes})
			resp := postJSON(t, ts.URL+"/v1/claim", tt.token, string(body))
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status=%d, want 200", resp.StatusCode)
			}
			cr := decodeJSON[ClaimResponse](t, resp.Body)
			if got := len(cr.Redirect) > 0; got != tt.wantRedirect {
				t.Errorf("redirect=%v (%v), want %v", got, cr.Redirect, tt.wantRedirect)
			}
			if cr.RequirePromoted != tt.wantRedirect {
				t.Errorf("require_promoted=%v, want %v: a redirect to a template's owner pins it", cr.RequirePromoted, tt.wantRedirect)
			}
			if mgr.provisionCalls != tt.wantProvision {
				t.Errorf("provisions=%d, want %d", mgr.provisionCalls, tt.wantProvision)
			}
			if mgr.gotRequirePromoted {
				t.Error("a local resolution must not be forced onto the promoted path")
			}
		})
	}
}

func TestARequiredPromotedClaimIsNeverSentToAWarmPeer(t *testing.T) {
	for _, tt := range []struct {
		name       string
		require    bool
		provision  error
		wantStatus int
		wantWarm   bool
	}{
		{"a plain claim follows the warm peer", false, pool.ErrUnknownTemplate, http.StatusOK, true},
		{"a required promoted claim answers 404 rather than a warm peer", true, pool.ErrUnknownTemplate, http.StatusNotFound, false},
		{"a plain claim at quota follows the warm peer", false, pool.ErrQuota, http.StatusOK, true},
		{"a required promoted claim at quota answers 429 rather than a warm peer", true, pool.ErrQuota, http.StatusTooManyRequests, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{claim: failClaim(tt.provision)}
			ts := newMeshTestServer(t, "sekret", mgr, &fakePlacer{addrs: []string{"warm:7777"}}, nil)

			body, _ := json.Marshal(ClaimRequest{Template: "ns/app", RequirePromoted: tt.require})
			code, cr := replyOf[ClaimResponse](t, http.MethodPost, ts.URL+"/v1/claim", "sekret", string(body))
			if code != tt.wantStatus || (len(cr.Redirect) > 0) != tt.wantWarm {
				t.Errorf("status=%d redirect=%v, want %d and warm redirect %v", code, cr.Redirect, tt.wantStatus, tt.wantWarm)
			}
		})
	}
}

func TestAClaimAtQuotaWithNoWarmPeerGoesToAPeerServingThePool(t *testing.T) {
	mgr := &fakeManager{claim: failClaim(pool.ErrQuota)}
	ts := newMeshTestServer(t, "sekret", mgr, &fakePlacer{poolPeers: []string{"cold:7777"}}, nil)
	code, cr := replyOf[ClaimResponse](t, http.MethodPost, ts.URL+"/v1/claim", "sekret", `{"template":"ns/app"}`)
	if code != http.StatusOK || !slices.Equal(cr.Redirect, []string{"cold:7777"}) {
		t.Errorf("status=%d redirect=%v, want a redirect to the peer serving the pool", code, cr.Redirect)
	}
}

func TestAPlainClaimRequiringAPromotedTemplateNeverColdBoots(t *testing.T) {
	for _, tt := range []struct {
		name         string
		require      bool
		held         bool
		warm         bool
		wantStatus   int
		wantPromoted bool
	}{
		{"required and held clones", true, true, false, http.StatusOK, true},
		{"required and absent is 404", true, false, false, http.StatusNotFound, true},
		{"required with a pool golden still clones the template", true, true, true, http.StatusOK, true},
		{"not required provisions as before", false, false, false, http.StatusOK, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{claim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
				return &types.Sandbox{ID: "sb_1", Token: "tok"}, nil
			}}
			if !tt.held && tt.require {
				mgr.claim = failClaim(pool.ErrUnknownTemplate)
			}
			if tt.warm {
				mgr.warmClaim = func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
					return &types.Sandbox{ID: "sb_warm", Token: "tok"}, nil
				}
			}
			ts := newTestServer(t, "sekret", mgr, nil)

			body, _ := json.Marshal(ClaimRequest{Template: "ns/app", RequirePromoted: tt.require})
			if code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", "sekret", string(body)); code != tt.wantStatus || mgr.provisionCalls != 1 || mgr.gotRequirePromoted != tt.wantPromoted {
				t.Errorf("status=%d provisions=%d promoted=%v, want %d 1 %v", code, mgr.provisionCalls, mgr.gotRequirePromoted, tt.wantStatus, tt.wantPromoted)
			}
			if tt.require && mgr.warmCalls != 0 {
				t.Errorf("a claim requiring the promoted template asked the warm pool %d times", mgr.warmCalls)
			}
		})
	}
}

func TestVolumeClaimValidatesKeyBeforePlacement(t *testing.T) {
	mgr := &fakeManager{
		volumePlacement: func(types.PoolKey, string, []string) (bool, error) {
			return false, pool.ErrNoEgress
		},
	}
	placer := &fakePlacer{volumeOwners: []string{"volume:7777"}}
	ts := newMeshTestServer(t, "", mgr, placer, nil)

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"rt:24.04","net":"egress","volumes":[{"name":"imagenet"}]}`); code != http.StatusConflict {
		t.Errorf("status=%d, want 409", code)
	}
	if mgr.provisionCalls != 0 || placer.volumeOwnerCalls != 0 || placer.templateVolumeCalls != 0 {
		t.Errorf("provision=%d volume owners=%d template-volume owners=%d",
			mgr.provisionCalls, placer.volumeOwnerCalls, placer.templateVolumeCalls)
	}
}

func TestVolumeClaimQuotaDoesNotRedirect(t *testing.T) {
	mgr := &fakeManager{warmClaim: failClaim(pool.ErrQuota)}
	placer := &fakePlacer{
		addrs: []string{"wrong-general-candidate:7777"}, volumeCandidates: []string{"wrong-volume-candidate:7777"},
	}
	ts := newMeshTestServer(t, "", mgr, placer, nil)

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", "", `{"template":"rt:24.04","volumes":[{"name":"imagenet"}]}`); code != http.StatusTooManyRequests {
		t.Errorf("status=%d, want 429", code)
	}
	if mgr.warmCalls != 1 || mgr.provisionCalls != 0 ||
		placer.candidateCalls != 0 || placer.volumeCandidateCalls != 0 {
		t.Errorf("warm=%d provision=%d candidates=%d volume candidates=%d",
			mgr.warmCalls, mgr.provisionCalls, placer.candidateCalls, placer.volumeCandidateCalls)
	}
}

func TestVolumeClaimRejectsShapeBeforePlacement(t *testing.T) {
	for _, body := range []string{
		`{"template":"rt:24.04","volumes":["data"]}`,
		`{"template":"rt:24.04","volumes":[{"name":"data"},{"name":"data"}]}`,
		`{"template":"rt:24.04","volumes":[{"name":"cocoon-data"}]}`,
		`{"template":"rt:24.04","volumes":[{"name":"data","mount":"relative"}]}`,
		`{"template":"rt:24.04","volumes":[{"name":"data","mount":"/datasets"},{"name":"other","mount":"/datasets/nested"}]}`,
		`{"template":"rt:24.04","volumes":[{"name":"a"},{"name":"b"},{"name":"c"},{"name":"d"},{"name":"e"},{"name":"f"},{"name":"g"},{"name":"h"},{"name":"i"}]}`,
	} {
		mgr := &fakeManager{}
		placer := &fakePlacer{addrs: []string{"warm-peer:7777"}, owners: []string{"owner:7777"}}
		ts := newMeshTestServer(t, "", mgr, placer, nil)

		if code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", "", body); code != http.StatusBadRequest {
			t.Errorf("body=%s status=%d, want 400", body, code)
		}
		if mgr.provisionCalls != 0 || placer.candidateCalls != 0 {
			t.Errorf("body=%s provision=%d candidates=%d", body, mgr.provisionCalls, placer.candidateCalls)
		}
	}
}

func TestOwnerEndpointNamesThisNodeForAGoodTokenAnd404sABadOne(t *testing.T) {
	mgr := &fakeManager{socket: func(_, token string) (string, error) {
		if token == "good" {
			return "/v/sock", nil
		}
		return "", pool.ErrUnknownSandbox
	}}
	ts := newMeshTestServer(t, "", mgr, nil, nil)

	resp := doReq(t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/owner", "good", "")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	body := decodeJSON[ownerReply](t, resp.Body)
	if body.OwnerAddr != "node-a:7777" {
		t.Errorf("owner %q, want node-a:7777", body.OwnerAddr)
	}

	if code := statusOf(t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/owner", "wrong", ""); code != http.StatusNotFound {
		t.Errorf("status %d, want 404", code)
	}
}

func TestOwnerEndpointAnswers404ForAClaimItsFencedNodeCannotServe(t *testing.T) {
	adopted := false
	mgr := &fakeManager{
		socket: func(string, string) (string, error) { return "", pool.ErrLeaseLost },
		adopt: func(string, string) (bool, error) {
			adopted = true
			return true, nil
		},
	}
	ts := newMeshTestServer(t, "", mgr, nil, nil)

	if code := statusOf(t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/owner", "good", ""); code != http.StatusNotFound || adopted {
		t.Errorf("fenced owner: status %d adopt tried %v, want 404 without an adoption", code, adopted)
	}
}

func TestOwnerEndpointAdoptsAnArchivedClaimItDoesNotHold(t *testing.T) {
	var adoptErr error
	mgr := &fakeManager{
		socket: func(string, string) (string, error) { return "", pool.ErrUnknownSandbox },
		adopt: func(id, token string) (bool, error) {
			return id == "sb_1" && token == "good", adoptErr
		},
	}
	ts := newMeshTestServer(t, "", mgr, nil, nil)

	code, body := replyOf[ownerReply](t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/owner", "good", "")
	if code != http.StatusOK || body.OwnerAddr != "node-a:7777" {
		t.Errorf("adopted: status %d owner %q, want 200 node-a:7777", code, body.OwnerAddr)
	}

	if code := statusOf(t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/owner", "wrong", ""); code != http.StatusNotFound {
		t.Errorf("not adopted: status %d, want 404", code)
	}

	adoptErr = fmt.Errorf("adopt sb_1: %w", pool.ErrArchiveStoreDown)
	if code := statusOf(t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_2/owner", "good", ""); code != http.StatusServiceUnavailable {
		t.Errorf("registry down: status %d, want 503", code)
	}
}

func TestOwnerEndpointTakesTheRootToken(t *testing.T) {
	tests := []struct {
		name, token, query string
		held, archived     bool
		want               int
		wantAdopt          bool
	}{
		{"root on the holder", "root", "", true, false, http.StatusOK, false},
		{"root adopts", "root", "", false, true, http.StatusOK, true},
		{"root with nothing to adopt", "root", "", false, false, http.StatusNotFound, true},
		{"root on the holder for a wake", "root", "?room=1", true, false, http.StatusOK, false},
		{"root adopts for a wake", "root", "?room=1", false, true, http.StatusOK, true},
		{"root with nothing to adopt for a wake", "root", "?room=1", false, false, http.StatusNotFound, true},
		{"the claim token on the holder", "good", "", true, true, http.StatusOK, false},
		{"the claim token adopts", "good", "", false, true, http.StatusOK, true},
		{"a tenant token gains nothing", "acme-token", "", true, true, http.StatusNotFound, true},
		{"a wrong token gains nothing", "wrong", "", true, true, http.StatusNotFound, true},
		{"no token", "", "", true, true, http.StatusUnauthorized, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var adoptedWith []string
			authorized := func(token string) bool { return token == "" || token == "good" }
			mgr := &fakeManager{
				socket: func(_, token string) (string, error) {
					if tt.held && authorized(token) {
						return "/v/sock", nil
					}
					return "", pool.ErrUnknownSandbox
				},
				adopt: func(_, token string) (bool, error) {
					adoptedWith = append(adoptedWith, token)
					return tt.archived && authorized(token), nil
				},
			}
			ts := newTenantTestServer(t, "root", []tenants.TenantSpec{{Name: "acme", Token: "acme-token"}}, mgr, nil)

			code, raw := bodyOf(t, http.MethodGet, ts.URL+"/v1/sandboxes/sb_1/owner"+tt.query, tt.token, "")
			if code != tt.want || code == http.StatusOK && !strings.Contains(string(raw), "node:7777") {
				t.Errorf("status %d body %s, want %d", code, raw, tt.want)
			}
			wantCred := pool.Cred{Token: tt.token}
			if tt.token == "root" {
				wantCred = pool.Cred{Operator: true}
			}
			if gotAdopt := len(adoptedWith) > 0; gotAdopt != tt.wantAdopt || gotAdopt && mgr.gotCred != wantCred {
				t.Errorf("adopt calls %d with %+v, want adopt %v with %+v", len(adoptedWith), mgr.gotCred, tt.wantAdopt, wantCred)
			}
			if mgr.adoptedForWake != (tt.wantAdopt && tt.query != "") {
				t.Errorf("adopted for a wake %v with query %q", mgr.adoptedForWake, tt.query)
			}
		})
	}
}

func TestPreviewHandlerZeroDeadlineMintsLiveToken(t *testing.T) {
	mgr := &fakeManager{claimDeadline: func(string, string) (time.Time, error) {
		return time.Time{}, nil
	}}
	ps := NewPreviewServer("secret", "node:7777", "node:7777", &fakePreviewMgr{})
	ts := serveTestServer(t, New("", "node:7777", mgr, &fakeDialer{}, nil, nil, nil, ps))

	resp := postJSON(t, ts.URL+"/v1/sandboxes/sb_1/preview", "", `{"token":"tok","port":8080,"ttl_seconds":300}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	out := decodeJSON[PreviewResponse](t, resp.Body)
	_, token, _ := strings.Cut(out.URL, "/p/")
	token = strings.TrimSuffix(token, "/")
	claims, ok := ps.verify(token)
	if !ok {
		t.Fatalf("minted token %q does not verify", token)
	}
	if claims.Exp <= time.Now().Unix() {
		t.Errorf("exp %d, want in the future", claims.Exp)
	}
}

func TestPreviewHandlerRejectsPortZero(t *testing.T) {
	mgr := &fakeManager{claimDeadline: func(string, string) (time.Time, error) {
		return time.Now().Add(time.Hour), nil
	}}
	ps := NewPreviewServer("secret", "node:7777", "node:7777", &fakePreviewMgr{})
	ts := serveTestServer(t, New("", "node:7777", mgr, &fakeDialer{}, nil, nil, nil, ps))

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/preview", "", `{"token":"tok","port":0}`); code != http.StatusBadRequest {
		t.Errorf("status %d, want 400 for port 0", code)
	}
}

func TestCheckpointClaimRedirectsToOwner(t *testing.T) {
	mgr := &fakeManager{}
	prober := &fakeProber{owners: []string{"owner-a:7777"}}
	ts := newProberTestServer(t, "sekret", mgr, prober)

	resp := postJSON(t, ts.URL+"/v1/checkpoints/ck_00000000000000aa/claim", "sekret", `{}`)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 carrying a redirect (the mesh redirect is a 200, not a 3xx)", resp.StatusCode)
	}
	got := decodeJSON[ClaimResponse](t, resp.Body)
	if !slices.Equal(got.Redirect, []string{"owner-a:7777"}) {
		t.Errorf("redirect = %v, want [owner-a:7777]", got.Redirect)
	}
	if got.ID != "" {
		t.Errorf("id = %q, want empty: a redirect and a delivered sandbox are mutually exclusive", got.ID)
	}
	if mgr.healCalls != 0 {
		t.Errorf("heal called %d times, want 0: a known owner must redirect, not heal", mgr.healCalls)
	}
}

func TestCheckpointClaimNoRedirectResolvesLocally(t *testing.T) {
	prober := &fakeProber{owners: []string{"owner-a:7777"}}
	ts := newProberTestServer(t, "sekret", &fakeManager{}, prober)

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/checkpoints/ck_00000000000000aa/claim", "sekret", `{"no_redirect":true}`); code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: a no_redirect retry must not bounce again", code)
	}
}

func TestCheckpointClaimNoOwnersIs404(t *testing.T) {
	mgr := &fakeManager{}
	ts := newProberTestServer(t, "sekret", mgr, nil)

	if code := statusOf(t, http.MethodPost, ts.URL+"/v1/checkpoints/ck_00000000000000aa/claim", "sekret", `{}`); code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
	if mgr.healCalls != 1 {
		t.Errorf("heal called %d times, want 1: a miss with no owner must still try heal", mgr.healCalls)
	}
}

func TestCheckpointClaimFallsBackToHealWhenNoOwner(t *testing.T) {
	mgr := &fakeManager{
		healCheckpoint: func(ckptID string) (*types.Sandbox, error) {
			return &types.Sandbox{ID: "sb_healed", Token: "htok", FromCheckpoint: ckptID}, nil
		},
	}
	ts := newProberTestServer(t, "sekret", mgr, nil)

	resp := postJSON(t, ts.URL+"/v1/checkpoints/ck_00000000000000aa/claim", "sekret", `{}`)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	got := decodeJSON[ClaimResponse](t, resp.Body)
	if got.ID != "sb_healed" {
		t.Errorf("id = %q, want the healed claim", got.ID)
	}
	if mgr.healCalls != 1 {
		t.Errorf("heal called %d times, want 1", mgr.healCalls)
	}
}

func TestCheckpointClaimNoRedirectGoesStraightToHeal(t *testing.T) {
	mgr := &fakeManager{
		healCheckpoint: func(ckptID string) (*types.Sandbox, error) {
			return &types.Sandbox{ID: "sb_healed", Token: "htok", FromCheckpoint: ckptID}, nil
		},
	}
	prober := &fakeProber{owners: []string{"owner-a:7777"}}
	ts := newProberTestServer(t, "sekret", mgr, prober)

	resp := postJSON(t, ts.URL+"/v1/checkpoints/ck_00000000000000aa/claim", "sekret", `{"no_redirect":true}`)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	got := decodeJSON[ClaimResponse](t, resp.Body)
	if len(got.Redirect) != 0 {
		t.Errorf("redirect = %v, want none: no_redirect must not bounce", got.Redirect)
	}
	if got.ID != "sb_healed" {
		t.Errorf("id = %q, want the healed claim", got.ID)
	}
	if mgr.healCalls != 1 {
		t.Errorf("heal called %d times, want 1", mgr.healCalls)
	}
}

func TestCheckpointClaimHealBusyIs503WithRetryAfter(t *testing.T) {
	mgr := &fakeManager{
		healCheckpoint: func(string) (*types.Sandbox, error) {
			return nil, pool.ErrHealBusy
		},
	}
	ts := newProberTestServer(t, "sekret", mgr, nil)

	resp := postJSON(t, ts.URL+"/v1/checkpoints/ck_00000000000000aa/claim", "sekret", `{}`)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got == "" {
		t.Error("Retry-After header missing on a 503")
	}
}

func TestCheckpointBlobUnknownIs404(t *testing.T) {
	ts := newTestServer(t, "sekret", &fakeManager{}, nil)

	if code := statusOf(t, http.MethodGet, ts.URL+"/v1/checkpoints/ck_00000000000000aa/blob", "sekret", ""); code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 so the puller tries the next owner", code)
	}
}

func TestCheckpointBlobStreamsRecord(t *testing.T) {
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "mem"), []byte("guest-pages"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	mgr := &fakeManager{ckptDir: src}
	ts := newTestServer(t, "sekret", mgr, nil)

	resp := doReq(t, http.MethodGet, ts.URL+"/v1/checkpoints/ck_00000000000000aa/blob", "sekret", "")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	dst := t.TempDir()
	if err := peer.Untar(resp.Body, dst); err != nil {
		t.Fatalf("Untar the streamed record: %v", err)
	}

	if got, err := os.ReadFile(filepath.Join(dst, "export", "mem")); err != nil || string(got) != "guest-pages" {
		t.Fatalf("streamed export/mem = %q, %v; want the record's bytes", got, err)
	}
	if _, err := os.Stat(filepath.Join(dst, "meta.json")); err != nil {
		t.Fatalf("meta.json missing from the streamed record: %v", err)
	}
}

func TestCheckpointBlobHeadUnauthenticated(t *testing.T) {
	const ckptID = "ck_00000000000000aa"
	mgr := &fakeManager{hasCheckpoint: map[string]bool{ckptID: true}}
	ts := newTestServer(t, "sekret", mgr, nil)

	head := func(id string) int {
		return statusOf(t, http.MethodHead, ts.URL+"/v1/checkpoints/"+id+"/blob", "", "")
	}
	if got := head(ckptID); got != http.StatusOK {
		t.Errorf("HEAD present, no token: status = %d, want 200", got)
	}
	if got := head("ck_00000000000000ff"); got != http.StatusNotFound {
		t.Errorf("HEAD missing, no token: status = %d, want 404", got)
	}

	if got := statusOf(t, http.MethodGet, ts.URL+"/v1/checkpoints/"+ckptID+"/blob", "", ""); got != http.StatusUnauthorized {
		t.Errorf("GET no token: status = %d, want 401", got)
	}
}

func TestCheckpointProbeRequiresValidMAC(t *testing.T) {
	const ckptID = "ck_00000000000000aa"
	key := peer.DeriveProbeKey([]byte("cluster-secret"))
	wrongKey := peer.DeriveProbeKey([]byte("other-secret"))
	mgr := &fakeManager{hasCheckpoint: map[string]bool{ckptID: true}}
	ts := newProbeAuthTestServer(t, mgr, key)

	head := func(sig string) int {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodHead, ts.URL+"/v1/checkpoints/"+ckptID+"/blob", nil)
		if sig != "" {
			req.Header.Set(peer.ProbeHeader, sig)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("head: %v", err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	if got := head(""); got != http.StatusUnauthorized {
		t.Errorf("no signature: status = %d, want 401", got)
	}
	if got := head(peer.SignProbe(wrongKey, ckptID)); got != http.StatusUnauthorized {
		t.Errorf("wrong-key signature: status = %d, want 401", got)
	}
	if got := head(peer.SignProbe(key, ckptID)); got != http.StatusOK {
		t.Errorf("valid signature: status = %d, want 200", got)
	}

	if got := head(peer.SignProbe(key, "ck_00000000000000ff")); got != http.StatusUnauthorized {
		t.Errorf("signature for a different id: status = %d, want 401", got)
	}
}

func TestCheckpointClaimProbesRealPeerAndRedirects(t *testing.T) {
	const ckptID = "ck_00000000000000aa"
	mgrB := &fakeManager{hasCheckpoint: map[string]bool{ckptID: true}}
	tsB := newTestServer(t, "sekret", mgrB, nil)

	prober := &peer.HTTPProber{Peers: func() []string { return []string{tsB.URL} }}
	mgrA := &fakeManager{}
	tsA := newProberTestServer(t, "sekret", mgrA, prober)

	resp := postJSON(t, tsA.URL+"/v1/checkpoints/"+ckptID+"/claim", "sekret", `{}`)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 carrying a redirect", resp.StatusCode)
	}
	got := decodeJSON[ClaimResponse](t, resp.Body)
	if !slices.Equal(got.Redirect, []string{tsB.URL}) {
		t.Errorf("redirect = %v, want [%s]", got.Redirect, tsB.URL)
	}
}

func TestClaimRejectsMetadataOrClaimRefOverABound(t *testing.T) {
	pairs := make([]string, 17)
	for i := range pairs {
		pairs[i] = fmt.Sprintf(`"k%d":"v"`, i)
	}
	for _, tt := range []struct {
		path, body, want string
	}{
		{"/v1/claim", `{"template":"rt:24.04","metadata":{"a=b":"v"}}`, "metadata key"},
		{"/v1/claim", `{"template":"rt:24.04","metadata":{` + strings.Join(pairs, ",") + `}}`, "at most 16 pairs"},
		{"/v1/claim", `{"template":"rt:24.04","volumes":[{"name":"data"}],"metadata":{"k":"` + strings.Repeat("v", 513) + `"}}`, "metadata value"},
		{"/v1/checkpoints/ck_00000000000000aa/claim", `{"metadata":{"":"v"}}`, "metadata key"},
		{"/v1/claim", `{"template":"rt:24.04","claim_ref":"ns/a\u0000b"}`, "claim_ref must"},
		{"/v1/claim", `{"template":"rt:24.04","volumes":[{"name":"data"}],"claim_ref":"` + strings.Repeat("r", 513) + `"}`, "claim_ref must"},
		{"/v1/sandboxes/sb_1/fork", `{"token":"tok","count":1,"claim_ref_prefix":"ns/\u0007"}`, "claim_ref_prefix must"},
	} {
		t.Run(tt.want+" "+tt.path, func(t *testing.T) {
			mgr := &fakeManager{}
			ts := newTestServer(t, "sekret", mgr, nil)
			code, got := replyOf[errorReply](t, http.MethodPost, ts.URL+tt.path, "sekret", tt.body)
			if code != http.StatusBadRequest || !strings.Contains(got.Error, tt.want) {
				t.Errorf("%s: status %d error %q, want 400 naming %q", tt.path, code, got.Error, tt.want)
			}
			if mgr.warmCalls+mgr.provisionCalls+mgr.healCalls != 0 || mgr.gotMetadata != nil {
				t.Errorf("%s: the manager ran on a rejected claim", tt.path)
			}
		})
	}
}

func TestClaimThreadsMetadataAndEnv(t *testing.T) {
	want := types.Metadata{"team": "a"}
	wantEnv := types.Env{"GW": {Value: "Bearer k", Guest: new(false)}}
	hit := func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
		return &types.Sandbox{ID: "sb_1", Token: "tok"}, nil
	}
	ckpt := func(string) (*types.Sandbox, error) { return &types.Sandbox{ID: "sb_1", Token: "tok"}, nil }
	warm := func(f *fakeManager) { f.warmClaim = hit }
	cold := func(*fakeManager) {}
	for _, tt := range []struct {
		name, path, body string
		setup            managerEdit
	}{
		{"warm", "/v1/claim", `{"template":"rt:24.04","metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, warm},
		{"provision", "/v1/claim", `{"template":"rt:24.04","metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, cold},
		{"volume warm", "/v1/claim", `{"template":"rt:24.04","volumes":[{"name":"data"}],"metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, warm},
		{"volume provision", "/v1/claim", `{"template":"rt:24.04","volumes":[{"name":"data"}],"metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, cold},
		{"volume promoted", "/v1/claim", `{"template":"rt:24.04","volumes":[{"name":"data"}],"require_promoted":true,"metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, func(f *fakeManager) { f.hasPromoted = true }},
		{"checkpoint", "/v1/checkpoints/ck_00000000000000aa/claim", `{"metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, func(f *fakeManager) { f.claimCheckpoint = ckpt }},
		{"checkpoint heal", "/v1/checkpoints/ck_00000000000000aa/claim", `{"metadata":{"team":"a"},"env":{"GW":{"value":"Bearer k","guest":false}}}`, func(f *fakeManager) { f.healCheckpoint = ckpt }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{}
			tt.setup(mgr)
			ts := newTestServer(t, "sekret", mgr, nil)
			if code := statusOf(t, http.MethodPost, ts.URL+tt.path, "sekret", tt.body); code != http.StatusOK || !maps.Equal(mgr.gotMetadata, want) || !mgr.gotEnv.Equal(wantEnv) {
				t.Errorf("%s: status %d, manager saw metadata %v env %v, want 200 and %v %v", tt.name, code, mgr.gotMetadata, mgr.gotEnv, want, wantEnv)
			}
		})
	}
}

func TestSandboxesFilterByMetadata(t *testing.T) {
	for _, tt := range []struct {
		query string
		code  int
		want  types.Metadata
	}{
		{"", http.StatusOK, nil},
		{"?metadata=team%3Da&metadata=env%3Dprod", http.StatusOK, types.Metadata{"team": "a", "env": "prod"}},
		{"?metadata=note%3Dx%3Dy", http.StatusOK, types.Metadata{"note": "x=y"}},
		{"?metadata=empty%3D", http.StatusOK, types.Metadata{"empty": ""}},
		{"?metadata=team", http.StatusBadRequest, nil},
		{"?metadata=", http.StatusBadRequest, nil},
		{"?metadata=%3Dv", http.StatusBadRequest, nil},
		{"?metadata=a%3D1&metadata=a%3D2", http.StatusBadRequest, nil},
	} {
		t.Run(tt.query, func(t *testing.T) {
			mgr := &fakeManager{}
			ts := newTestServer(t, "root", mgr, nil)
			if code := statusOf(t, http.MethodGet, ts.URL+"/v1/sandboxes"+tt.query, "root", ""); code != tt.code || !maps.Equal(mgr.gotMetadata, tt.want) {
				t.Errorf("%q: status %d, manager saw %v, want %d and %v", tt.query, code, mgr.gotMetadata, tt.code, tt.want)
			}
		})
	}
}

func TestSandboxesPageByCursor(t *testing.T) {
	const cursor = "sb_00000000000000aa"
	rows := []pool.SandboxSummary{{ID: "sb_00000000000000ab"}, {ID: "sb_00000000000000ac"}}
	listed := 0
	mgr := &fakeManager{sandboxIndex: func(string, string) []pool.SandboxSummary { return rows[:listed] }}
	ts := newTestServer(t, "root", mgr, nil)
	for _, tt := range []struct {
		query    string
		rows     int
		code     int
		wantPage [2]string
		wantNext string
	}{
		{"", 2, http.StatusOK, [2]string{"", "0"}, ""},
		{"?claim_ref=gone", 0, http.StatusOK, [2]string{"", "0"}, ""},
		{"?claim_ref=gone&limit=2", 0, http.StatusOK, [2]string{"", "2"}, ""},
		{"?after=" + cursor, 2, http.StatusOK, [2]string{cursor, "0"}, ""},
		{"?limit=2&after=" + cursor, 2, http.StatusOK, [2]string{cursor, "2"}, "sb_00000000000000ac"},
		{"?limit=1", 1, http.StatusOK, [2]string{"", "1"}, "sb_00000000000000ab"},
		{"?limit=3", 2, http.StatusOK, [2]string{"", "3"}, ""},
		{"?limit=0", 0, http.StatusBadRequest, [2]string{"unset"}, ""},
		{"?limit=-1", 0, http.StatusBadRequest, [2]string{"unset"}, ""},
		{"?limit=10001", 0, http.StatusBadRequest, [2]string{"unset"}, ""},
		{"?limit=x", 0, http.StatusBadRequest, [2]string{"unset"}, ""},
	} {
		t.Run(tt.query, func(t *testing.T) {
			mgr.gotSandboxPage = [2]string{"unset"}
			listed = tt.rows
			code, body := bodyOf(t, http.MethodGet, ts.URL+"/v1/sandboxes"+tt.query, "root", "")
			if code != tt.code || mgr.gotSandboxPage != tt.wantPage {
				t.Fatalf("status %d, manager got %v, want %d and %v", code, mgr.gotSandboxPage, tt.code, tt.wantPage)
			}
			if code != http.StatusOK {
				return
			}
			var got SandboxListResponse
			if err := json.Unmarshal(body, &got); err != nil || got.Next != tt.wantNext || len(got.Sandboxes) != tt.rows {
				t.Errorf("body %s (%v), want next %q and %d rows", body, err, tt.wantNext, tt.rows)
			}
			if tt.wantNext == "" && strings.Contains(string(body), `"next"`) {
				t.Errorf("body %s carries next on a last or unlimited page", body)
			}
		})
	}
}

func TestExpireActionThreadsThroughEveryDecoder(t *testing.T) {
	ckpt := func(string) (*types.Sandbox, error) { return &types.Sandbox{ID: "sb_1", Token: "tok"}, nil }
	for _, tt := range []struct {
		name, path, body string
		setup            managerEdit
	}{
		{"claim", "/v1/claim", `{"template":"rt:24.04","on_expire":"archive"}`, func(*fakeManager) {}},
		{"volume claim", "/v1/claim", `{"template":"rt:24.04","volumes":[{"name":"data"}],"on_expire":"archive"}`, func(*fakeManager) {}},
		{"checkpoint", "/v1/checkpoints/ck_00000000000000aa/claim", `{"on_expire":"archive"}`, func(f *fakeManager) { f.claimCheckpoint = ckpt }},
		{"checkpoint heal", "/v1/checkpoints/ck_00000000000000aa/claim", `{"on_expire":"archive"}`, func(f *fakeManager) { f.healCheckpoint = ckpt }},
		{"fork", "/v1/sandboxes/sb_1/fork", `{"token":"tok","count":1,"on_expire":"archive"}`, func(f *fakeManager) {
			f.fork = func(string, string, int, time.Duration) ([]*types.Sandbox, error) {
				return []*types.Sandbox{{ID: "sb_2", Token: "tok2"}}, nil
			}
		}},
		{"renew", "/v1/sandboxes/sb_1/renew", `{"on_expire":"archive"}`, func(f *fakeManager) {
			f.renew = func(string, string, time.Duration) (time.Time, error) { return time.Now(), nil }
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{}
			tt.setup(mgr)
			ts := newTestServer(t, "sekret", mgr, nil)
			if code := statusOf(t, http.MethodPost, ts.URL+tt.path, "sekret", tt.body); code != http.StatusOK || mgr.gotOnExpire != types.ExpireArchive {
				t.Errorf("%s: status %d, manager saw on_expire %q, want 200 and archive", tt.name, code, mgr.gotOnExpire)
			}

			mgr = &fakeManager{}
			tt.setup(mgr)
			ts = newTestServer(t, "sekret", mgr, nil)
			code, got := replyOf[errorReply](t, http.MethodPost, ts.URL+tt.path, "sekret", strings.Replace(tt.body, `"archive"`, `"pause"`, 1))
			if code != http.StatusBadRequest || !strings.Contains(got.Error, "on_expire") {
				t.Errorf("%s with on_expire pause: status %d error %q, want 400 naming on_expire", tt.name, code, got.Error)
			}
		})
	}
}

func TestTunVerbIsRootOnlyAndPassesOnlyTheNamedFields(t *testing.T) {
	var gotEnabled *bool
	var gotProfile *string
	mgr := &fakeManager{setTun: func(id string, enabled *bool, profile *string) error {
		if id != "sb_1" {
			return pool.ErrUnknownSandbox
		}
		gotEnabled, gotProfile = enabled, profile
		return nil
	}}
	ts := newTenantTestServer(t, "sekret", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	put := func(t *testing.T, token, id, body string) int {
		t.Helper()
		return statusOf(t, http.MethodPut, ts.URL+"/v1/sandboxes/"+id+"/tun", token, body)
	}
	if code := put(t, "sekret", "sb_1", `{"enabled": false}`); code != http.StatusNoContent {
		t.Fatalf("status %d, want 204", code)
	}
	if gotEnabled == nil || *gotEnabled || gotProfile != nil {
		t.Errorf("manager got enabled %v profile %v, want false and no profile", gotEnabled, gotProfile)
	}
	if code := put(t, "sekret", "sb_1", `{"profile": "res"}`); code != http.StatusNoContent || gotEnabled != nil || gotProfile == nil || *gotProfile != "res" {
		t.Errorf("profile only: status %d, enabled %v profile %v", code, gotEnabled, gotProfile)
	}
	for _, tt := range []struct {
		name, token, id, body string
		want                  int
	}{
		{"tenant token", "acme-tok", "sb_1", `{"enabled": true}`, http.StatusForbidden},
		{"no token", "", "sb_1", `{"enabled": true}`, http.StatusUnauthorized},
		{"bad profile", "sekret", "sb_1", `{"profile": "two words"}`, http.StatusBadRequest},
		{"unknown field", "sekret", "sb_1", `{"quota": 1}`, http.StatusBadRequest},
		{"unknown sandbox", "sekret", "sb_2", `{"enabled": true}`, http.StatusNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if code := put(t, tt.token, tt.id, tt.body); code != tt.want {
				t.Errorf("%s: status %d, want %d", tt.name, code, tt.want)
			}
		})
	}
}

func TestEgressLimitVerbIsRootOnlyAndPassesTheDecodedLimit(t *testing.T) {
	var calls int
	var gotID string
	var gotLimit types.EgressLimit
	var failWith error
	mgr := &fakeManager{setEgressLimit: func(id string, l types.EgressLimit) error {
		calls++
		gotID, gotLimit = id, l
		return failWith
	}}
	ts := newTenantTestServer(t, "sekret", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	for _, tt := range []struct {
		name, token, body string
		failWith          error
		want              int
		wantCalls         int
		wantLimit         types.EgressLimit
	}{
		{"root sets both rates", "sekret", `{"tx_bytes_per_second": 1000, "rx_bytes_per_second": 2000}`, nil, http.StatusNoContent, 1, types.EgressLimit{TxBytesPerSecond: 1000, RxBytesPerSecond: 2000}},
		{"root sets one rate", "sekret", `{"rx_bytes_per_second": 500}`, nil, http.StatusNoContent, 1, types.EgressLimit{RxBytesPerSecond: 500}},
		{"root clears the limit", "sekret", `{}`, nil, http.StatusNoContent, 1, types.EgressLimit{}},
		{"tenant token", "acme-tok", `{"tx_bytes_per_second": 1000}`, nil, http.StatusForbidden, 0, types.EgressLimit{}},
		{"sandbox token", "tok", `{"tx_bytes_per_second": 1000}`, nil, http.StatusUnauthorized, 0, types.EgressLimit{}},
		{"no token", "", `{"tx_bytes_per_second": 1000}`, nil, http.StatusUnauthorized, 0, types.EgressLimit{}},
		{"unknown field", "sekret", `{"tx_bytes_per_second": 1000, "burst": 1}`, nil, http.StatusBadRequest, 0, types.EgressLimit{}},
		{"negative tx", "sekret", `{"tx_bytes_per_second": -1}`, nil, http.StatusBadRequest, 0, types.EgressLimit{}},
		{"negative rx", "sekret", `{"rx_bytes_per_second": -1}`, nil, http.StatusBadRequest, 0, types.EgressLimit{}},
		{"unknown sandbox", "sekret", `{"tx_bytes_per_second": 1000}`, pool.ErrUnknownSandbox, http.StatusNotFound, 1, types.EgressLimit{TxBytesPerSecond: 1000}},
		{"evacuating sandbox", "sekret", `{"tx_bytes_per_second": 1000}`, pool.ErrEvacuating, http.StatusServiceUnavailable, 1, types.EgressLimit{TxBytesPerSecond: 1000}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls, gotID, gotLimit, failWith = 0, "", types.EgressLimit{}, tt.failWith
			code := statusOf(t, http.MethodPut, ts.URL+"/v1/sandboxes/sb_1/egress-limit", tt.token, tt.body)
			if code != tt.want || calls != tt.wantCalls {
				t.Fatalf("status %d with %d manager calls, want %d with %d", code, calls, tt.want, tt.wantCalls)
			}
			if tt.wantCalls > 0 && (gotID != "sb_1" || gotLimit != tt.wantLimit) {
				t.Errorf("manager got %q %+v, want sb_1 %+v", gotID, gotLimit, tt.wantLimit)
			}
		})
	}
}

func TestCPUWeightVerbIsRootOnlyAndPassesTheWeight(t *testing.T) {
	var calls, gotWeight int
	var gotID string
	var failWith error
	mgr := &fakeManager{setCPUWeight: func(id string, weight int) error {
		calls++
		gotID, gotWeight = id, weight
		return failWith
	}}
	ts := newTenantTestServer(t, "sekret", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	for _, tt := range []struct {
		name, token, body string
		failWith          error
		want              int
		wantCalls         int
		wantWeight        int
	}{
		{"root sets a weight", "sekret", `{"cpu_weight": 500}`, nil, http.StatusNoContent, 1, 500},
		{"root sets the lowest weight", "sekret", `{"cpu_weight": 1}`, nil, http.StatusNoContent, 1, 1},
		{"root sets the highest weight", "sekret", `{"cpu_weight": 10000}`, nil, http.StatusNoContent, 1, 10000},
		{"root sets zero", "sekret", `{"cpu_weight": 0}`, nil, http.StatusNoContent, 1, 0},
		{"root restores the default", "sekret", `{}`, nil, http.StatusNoContent, 1, 0},
		{"tenant token", "acme-tok", `{"cpu_weight": 500}`, nil, http.StatusForbidden, 0, 0},
		{"sandbox token", "tok", `{"cpu_weight": 500}`, nil, http.StatusUnauthorized, 0, 0},
		{"no token", "", `{"cpu_weight": 500}`, nil, http.StatusUnauthorized, 0, 0},
		{"unknown field", "sekret", `{"weight": 500}`, nil, http.StatusBadRequest, 0, 0},
		{"negative", "sekret", `{"cpu_weight": -1}`, nil, http.StatusBadRequest, 0, 0},
		{"above the range", "sekret", `{"cpu_weight": 10001}`, nil, http.StatusBadRequest, 0, 0},
		{"unknown sandbox", "sekret", `{"cpu_weight": 500}`, pool.ErrUnknownSandbox, http.StatusNotFound, 1, 500},
		{"older cocoon", "sekret", `{"cpu_weight": 500}`, pool.ErrNoCPUWeight, http.StatusConflict, 1, 500},
		{"evacuating sandbox", "sekret", `{"cpu_weight": 500}`, pool.ErrEvacuating, http.StatusServiceUnavailable, 1, 500},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls, gotID, gotWeight, failWith = 0, "", 0, tt.failWith
			code := statusOf(t, http.MethodPut, ts.URL+"/v1/sandboxes/sb_1/cpu-weight", tt.token, tt.body)
			if code != tt.want || calls != tt.wantCalls {
				t.Fatalf("status %d with %d manager calls, want %d with %d", code, calls, tt.want, tt.wantCalls)
			}
			if tt.wantCalls > 0 && (gotID != "sb_1" || gotWeight != tt.wantWeight) {
				t.Errorf("manager got %q %d, want sb_1 %d", gotID, gotWeight, tt.wantWeight)
			}
		})
	}
}

func TestClaimTakesACPUWeightFromTheRootAlone(t *testing.T) {
	for _, tt := range []struct {
		name, root, token, weight string
		want                      int
		wantWeight                int
	}{
		{"root", rootToken, rootToken, "500", http.StatusOK, 500},
		{"lowest", rootToken, rootToken, "1", http.StatusOK, 1},
		{"highest", rootToken, rootToken, "10000", http.StatusOK, 10000},
		{"zero", rootToken, rootToken, "0", http.StatusOK, 0},
		{"open server", "", "", "500", http.StatusOK, 500},
		{"operator", rootToken, operatorToken, "500", http.StatusForbidden, 0},
		{"tenant", rootToken, tenantToken, "500", http.StatusForbidden, 0},
		{"tenant without a weight", rootToken, tenantToken, "0", http.StatusOK, 0},
		{"negative", rootToken, rootToken, "-1", http.StatusBadRequest, 0},
		{"above the range", rootToken, rootToken, "10001", http.StatusBadRequest, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeManager{tenants: []tenants.TenantSpec{{Name: "acme", Token: tenantToken}}}
			srv := New(tt.root, "node:7777", mgr, &fakeDialer{}, nil, nil, nil, nil)
			srv.SetTokens(operatorToken, "", "")
			ts := httptest.NewServer(srv.Handler())
			defer ts.Close()
			code := statusOf(t, http.MethodPost, ts.URL+"/v1/claim", tt.token, `{"template":"rt:24.04","cpu_weight":`+tt.weight+`}`)
			if code != tt.want || mgr.gotCPUWeight != tt.wantWeight {
				t.Errorf("status %d with weight %d, want %d with %d", code, mgr.gotCPUWeight, tt.want, tt.wantWeight)
			}
			if claims := mgr.warmCalls + mgr.provisionCalls; (claims > 0) != (tt.want == http.StatusOK) {
				t.Errorf("manager calls %d at status %d", claims, code)
			}
		})
	}
}

func TestAnOlderCocoonTellsTheCallerWhyItRefusesAWeight(t *testing.T) {
	const reason = "cpu_weight requires Cocoon >= v0.8.5; installed version is v0.8.4"
	refusal := fmt.Errorf("%w: %w", pool.ErrNoCPUWeight, errors.New(reason))
	mgr := &fakeManager{
		setCPUWeight: func(string, int) error { return refusal },
		warmClaim: func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) {
			return nil, refusal
		},
	}
	ts := newTestServer(t, rootToken, mgr, &fakeDialer{})
	for _, tt := range []struct{ method, path, body string }{
		{http.MethodPost, "/v1/claim", `{"template":"rt:24.04","cpu_weight":500}`},
		{http.MethodPut, "/v1/sandboxes/sb_1/cpu-weight", `{"cpu_weight":500}`},
	} {
		code, body := bodyOf(t, tt.method, ts.URL+tt.path, rootToken, tt.body)
		if code != http.StatusConflict || !strings.Contains(string(body), "v0.8.5") || !strings.Contains(string(body), "v0.8.4") {
			t.Errorf("%s %s = %d %s, want 409 with both versions", tt.method, tt.path, code, body)
		}
	}
	if mgr.provisionCalls != 0 {
		t.Errorf("the refused claim went on to %d provisions", mgr.provisionCalls)
	}
}

func TestAllStatsAnswersUnavailableWhenTheListingFails(t *testing.T) {
	mgr := &fakeManager{allStats: func(context.Context) ([]pool.SandboxStats, error) {
		return nil, errors.New("cocoon vm list: exit 1")
	}}
	ts := newTestServer(t, rootToken, mgr, &fakeDialer{})
	code, body := bodyOf(t, http.MethodGet, ts.URL+"/v1/stats", rootToken, "")
	if code != http.StatusServiceUnavailable {
		t.Errorf("GET /v1/stats = %d, want 503", code)
	}
	if strings.Contains(string(body), "exit 1") {
		t.Errorf("503 body %q leaks the engine error", body)
	}
}

func TestBalloonVerbIsRootOrOperatorPassesTheTargetAndMapsItsRefusals(t *testing.T) {
	var calls int
	var gotID, gotTarget string
	var failWith error
	mgr := &fakeManager{setBalloon: func(id, target string) (types.VMBalloon, error) {
		calls++
		gotID, gotTarget = id, target
		return types.VMBalloon{Target: 2 << 30, Actual: new(int64), Default: 1 << 30}, failWith
	}}
	ts := newTenantTestServer(t, "sekret", []tenants.TenantSpec{{Name: "acme", Token: "acme-tok"}}, mgr, nil)
	for _, tt := range []struct {
		name, token, body string
		failWith          error
		want              int
		wantCalls         int
	}{
		{"root sets a target", "sekret", `{"target": "50%"}`, nil, http.StatusOK, 1},
		{"tenant token", "acme-tok", `{"target": "50%"}`, nil, http.StatusForbidden, 0},
		{"sandbox token", "tok", `{"target": "50%"}`, nil, http.StatusUnauthorized, 0},
		{"no token", "", `{"target": "50%"}`, nil, http.StatusUnauthorized, 0},
		{"unknown field", "sekret", `{"target": "50%", "idle_seconds": 60}`, nil, http.StatusBadRequest, 0},
		{"a target cocoon rejects", "sekret", `{"target": "4G"}`, fmt.Errorf("%w: balloon size 4294967296 must be below guest memory 2147483648", pool.ErrBalloonTarget), http.StatusBadRequest, 1},
		{"unknown sandbox", "sekret", `{"target": "50%"}`, pool.ErrUnknownSandbox, http.StatusNotFound, 1},
		{"cocoon without vm balloon", "sekret", `{"target": "50%"}`, pool.ErrBalloonOff, http.StatusConflict, 1},
		{"no balloon device", "sekret", `{"target": "50%"}`, pool.ErrNoBalloon, http.StatusConflict, 1},
		{"hibernated", "sekret", `{"target": "50%"}`, pool.ErrPaused, http.StatusConflict, 1},
		{"archived", "sekret", `{"target": "50%"}`, pool.ErrArchived, http.StatusConflict, 1},
		{"moving", "sekret", `{"target": "50%"}`, pool.ErrEvacuating, http.StatusServiceUnavailable, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls, gotID, gotTarget, failWith = 0, "", "", tt.failWith
			code := statusOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/balloon", tt.token, tt.body)
			if code != tt.want || calls != tt.wantCalls {
				t.Fatalf("status %d with %d manager calls, want %d with %d", code, calls, tt.want, tt.wantCalls)
			}
			if tt.wantCalls > 0 && gotID != "sb_1" {
				t.Errorf("manager got %q, want sb_1", gotID)
			}
		})
	}
	failWith = nil
	code, body := bodyOf(t, http.MethodPost, ts.URL+"/v1/sandboxes/sb_1/balloon", "sekret", `{"target": "1073741824"}`)
	if code != http.StatusOK || gotTarget != "1073741824" || !strings.Contains(string(body), `"actual":0`) || !strings.Contains(string(body), `"default":1073741824`) {
		t.Errorf("reply %d %s for target %q, want cocoon's report passed through with a reported zero", code, body, gotTarget)
	}
}

type ownerReply struct {
	OwnerAddr string `json:"owner_addr"`
}

type errorReply struct {
	Error string `json:"error"`
}

type claimFunc func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error)

func failClaim(err error) claimFunc {
	return func(context.Context, types.PoolKey, time.Duration) (*types.Sandbox, error) { return nil, err }
}

type sandboxVerbFunc func(string, string) error

type checkpointClaimFunc func(string) (*types.Sandbox, error)

type idActionFunc func(string) error

type guestFunc func(net.Conn)

type managerEdit func(*fakeManager)

type fakeManager struct {
	counters             pool.Counters
	registerVolume       func(context.Context, string, types.VolumeRegistration) error
	unregisterVolume     func(context.Context, string) error
	getVolumes           func(string, string) (types.SandboxVolumesResponse, error)
	setVolumes           func(string, string, []types.Volume) (types.SandboxVolumesResponse, error)
	patchVolumes         func(string, string, types.VolumePatch) (types.SandboxVolumesResponse, error)
	tenants              []tenants.TenantSpec
	setTenants           func(specs []tenants.TenantSpec) error
	putTenant            func(spec tenants.TenantSpec) error
	deleteTenant         idActionFunc
	tenantList           []pool.TenantInfo
	tenantErr            error
	gotEgressClass       string
	gotTenantPage        [2]string
	gotSandboxPage       [2]string
	ckptDir              string
	hasCheckpoint        map[string]bool
	claim                claimFunc
	warmClaim            claimFunc
	release              sandboxVerbFunc
	releaseOp            idActionFunc
	socket               func(id, token string) (string, error)
	adopt                func(id, token string) (bool, error)
	adoptedForWake       bool
	gotCred              pool.Cred
	dialPort             func(id, token string, port uint16) (net.Conn, error)
	dialPortAwake        func(id, token string, port uint16) (net.Conn, error)
	fenced               <-chan struct{}
	hibernate            sandboxVerbFunc
	wake                 sandboxVerbFunc
	renew                func(id, token string, ttl time.Duration) (time.Time, error)
	fork                 func(id, token string, count int, ttl time.Duration) ([]*types.Sandbox, error)
	promote              func(id, token, template string) error
	promoteContentDigest string

	deleteGolden  func(key types.PoolKey) error
	hasGolden     bool
	hasPoolGolden bool
	hasPromoted   bool

	audited             func(id string, line []byte)
	auditedBy           func(caller string)
	tokenRead           func(id, caller string)
	checkpoint          func(id, token, name string) (types.Checkpoint, error)
	claimCheckpoint     checkpointClaimFunc
	healCheckpoint      checkpointClaimFunc
	healCalls           int
	deleteCheckpoint    idActionFunc
	setPools            func(pools []config.PoolSpec) error
	setInstanceMetadata func(id string, doc []byte) error
	setTun              func(id string, enabled *bool, profile *string) error
	setEgressLimit      func(id string, l types.EgressLimit) error
	setCPUWeight        func(id string, weight int) error
	setBalloon          func(id, target string) (types.VMBalloon, error)
	infoPools           []pool.PoolInfo
	infoTemplates       []pool.TemplateInfo
	labeled             []string
	labelErr            error
	envSet              []string
	envPatched          []string
	gotPatch            types.EnvPatch
	envErr              error
	env                 types.Env
	claimDeadline       func(id, token string) (time.Time, error)
	move                func(id, addr string, maxDowntime time.Duration) (pool.MoveResult, error)

	gotTenant          string
	gotDigest          string
	gotClaimRef        string
	gotMetadata        types.Metadata
	gotEnv             types.Env
	gotOnExpire        types.ExpireAction
	gotWarmVolumes     []types.Volume
	gotRequirePromoted bool
	gotNoEgress        bool
	gotCPUWeight       int
	netRoute           types.NetRoute
	warmCalls          int
	provisionCalls     int
	gotNoForward       bool
	tenantClaims       map[string]int
	volumePlacement    func(key types.PoolKey, tenant string, names []string) (bool, error)
	volumeCatalog      func(tenant string, holders map[string]int) []types.VolumeInfo
	sandboxIndex       func(tenant, claimRef string) []pool.SandboxSummary
	sandboxByID        func(id string) (pool.SandboxSummary, bool)
	allStats           func(context.Context) ([]pool.SandboxStats, error)
	draining           bool
	cordoned           bool
	cordonErr          error
	evacuated          bool
	evacuateLeft       int
	memoryLow          bool
	anonBytes          int
	reader             *fakeReader
	unreachable        chan string
}

func (f *fakeManager) RegisterVolume(ctx context.Context, name string, spec types.VolumeRegistration) error {
	return f.registerVolume(ctx, name, spec)
}

func (f *fakeManager) UnregisterVolume(ctx context.Context, name string) error {
	return f.unregisterVolume(ctx, name)
}

func (f *fakeManager) GetVolumes(id, tenant string) (types.SandboxVolumesResponse, error) {
	return f.getVolumes(id, tenant)
}

func (f *fakeManager) SetVolumes(_ context.Context, id, tenant string, v []types.Volume) (types.SandboxVolumesResponse, error) {
	return f.setVolumes(id, tenant, v)
}

func (f *fakeManager) PatchVolumes(_ context.Context, id, tenant string, p types.VolumePatch) (types.SandboxVolumesResponse, error) {
	return f.patchVolumes(id, tenant, p)
}

func (f *fakeManager) ClaimWarm(ctx context.Context, key types.PoolKey, o pool.ClaimOptions) (*types.Sandbox, error) {
	f.warmCalls++
	f.record(o)
	f.gotEgressClass = o.EgressClass
	f.gotWarmVolumes = slices.Clone(o.Volumes)
	if f.warmClaim == nil {
		return nil, pool.ErrNoWarm
	}
	return f.warmClaim(ctx, key, o.TTL)
}

func (f *fakeManager) NetRoute(*types.Sandbox) types.NetRoute { return f.netRoute }

func (f *fakeManager) ClaimProvision(ctx context.Context, key types.PoolKey, o pool.ClaimOptions) (*types.Sandbox, error) {
	f.provisionCalls++
	f.record(o)
	f.gotRequirePromoted = o.RequirePromoted
	if f.claim == nil {
		return &types.Sandbox{ID: "sb_1", Token: "tok", Volumes: slices.Clone(o.Volumes)}, nil
	}
	return f.claim(ctx, key, o.TTL)
}

func (f *fakeManager) Release(_ context.Context, id string, cred pool.Cred) error {
	if cred.Operator {
		if f.releaseOp == nil {
			return nil
		}
		return f.releaseOp(id)
	}
	if f.release == nil {
		return nil
	}
	return f.release(id, cred.Token)
}

func (f *fakeManager) AgentSocket(id string, cred pool.Cred) (string, error) {
	if f.socket == nil {
		return "/v/sock", nil
	}
	return f.socket(id, credToken(cred))
}

func (f *fakeManager) Adopt(_ context.Context, id string, cred pool.Cred, room bool) (bool, error) {
	f.gotCred = cred
	f.adoptedForWake = f.adoptedForWake || room
	if f.adopt == nil {
		return false, nil
	}
	return f.adopt(id, credToken(cred))
}

func (f *fakeManager) WakeAgentSocket(_ context.Context, id string, cred pool.Cred) (string, <-chan struct{}, func(), error) {
	if f.reader != nil {
		f.reader.wake()
	}
	sock, err := f.AgentSocket(id, cred)
	if err != nil {
		return "", nil, nil, err
	}
	return sock, f.fenced, func() {}, nil
}

func (f *fakeManager) NoteUnreachable(id string) {
	if f.unreachable != nil {
		f.unreachable <- id
	}
}

func (f *fakeManager) WakeAgentSocketOrRead(ctx context.Context, id string, cred pool.Cred) (string, <-chan struct{}, func(), error) {
	if f.reader != nil && f.reader.source() != "" {
		return "", nil, nil, pool.ErrSleeping
	}
	return f.WakeAgentSocket(ctx, id, cred)
}

func (f *fakeManager) SleepingSource(_, _ string) string {
	if f.reader == nil {
		return ""
	}
	return f.reader.source()
}

func (f *fakeManager) DialReader(_ context.Context, _, _ string) (net.Conn, string, error) {
	if f.reader == nil {
		return nil, "", pool.ErrNoReader
	}
	return f.reader.dial()
}

func (f *fakeManager) Renew(_ context.Context, id string, cred pool.Cred, ttl time.Duration, onExpire types.ExpireAction) (time.Time, error) {
	f.gotOnExpire = onExpire
	if f.renew == nil {
		return time.Time{}, pool.ErrUnknownSandbox
	}
	return f.renew(id, credToken(cred), ttl)
}

func (f *fakeManager) DialPort(_ context.Context, id string, cred pool.Cred, port uint16) (net.Conn, error) {
	if f.dialPort == nil {
		return nil, pool.ErrUnknownSandbox
	}
	return f.dialPort(id, credToken(cred), port)
}

func (f *fakeManager) DialPortAwake(_ context.Context, id string, cred pool.Cred, port uint16) (net.Conn, error) {
	if f.dialPortAwake == nil {
		return nil, pool.ErrUnknownSandbox
	}
	return f.dialPortAwake(id, credToken(cred), port)
}

func (f *fakeManager) Hibernate(_ context.Context, id string, cred pool.Cred) error {
	if f.hibernate == nil {
		return nil
	}
	return f.hibernate(id, credToken(cred))
}

func (f *fakeManager) Fork(_ context.Context, id string, cred pool.Cred, count int, ttl time.Duration, onExpire types.ExpireAction, _ string) ([]*types.Sandbox, error) {
	f.gotOnExpire, f.gotCred = onExpire, cred
	if f.fork == nil {
		return nil, pool.ErrUnknownSandbox
	}
	return f.fork(id, credToken(cred), count, ttl)
}

func (f *fakeManager) Promote(_ context.Context, id string, cred pool.Cred, template, tenant string) (types.PoolKey, string, error) {
	f.gotTenant, f.gotCred = tenant, cred
	if f.promote == nil {
		return types.PoolKey{}, "", pool.ErrUnknownSandbox
	}
	if err := f.promote(id, credToken(cred), template); err != nil {
		return types.PoolKey{}, "", err
	}
	return types.PoolKey{Template: template, Net: types.NetNone, Size: types.SizeSmall}, f.promoteContentDigest, nil
}

func (f *fakeManager) DeleteTemplate(_ context.Context, key types.PoolKey, tenant, digest string) error {
	f.gotTenant, f.gotDigest = tenant, digest
	if f.deleteGolden == nil {
		return pool.ErrUnknownTemplate
	}
	return f.deleteGolden(key)
}

func (f *fakeManager) HasGolden(context.Context, types.PoolKey, string) bool {
	return f.hasGolden
}

func (f *fakeManager) HasPoolGolden(types.PoolKey) bool {
	return f.hasPoolGolden
}

func (f *fakeManager) HasPromotedTemplate(context.Context, types.PoolKey, string) bool {
	return f.hasPromoted
}

func (f *fakeManager) ClaimDeadline(id, token string) (time.Time, error) {
	if f.claimDeadline != nil {
		return f.claimDeadline(id, token)
	}
	if f.socket == nil {
		return time.Now().Add(time.Hour), nil
	}
	if _, err := f.socket(id, token); err != nil {
		return time.Time{}, pool.ErrUnknownSandbox
	}
	return time.Now().Add(time.Hour), nil
}

func (f *fakeManager) Counters() pool.Counters { return f.counters }

func (f *fakeManager) TenantClaims() map[string]int { return f.tenantClaims }

func (f *fakeManager) TenantByToken(_ context.Context, token string) (*tenants.TenantRecord, error) {
	if f.tenantErr != nil {
		return nil, f.tenantErr
	}
	for _, t := range f.tenants {
		if t.Token == token {
			return &tenants.TenantRecord{Name: t.Name, MaxClaims: t.MaxClaims, EgressClass: t.EgressClass}, nil
		}
	}
	return nil, pool.ErrUnknownTenant
}

func (f *fakeManager) Tenants(_ context.Context, after string, limit int) (pool.TenantPage, error) {
	f.gotTenantPage = [2]string{after, strconv.Itoa(limit)}
	return pool.TenantPage{Tenants: f.tenantList, Digest: "set-digest"}, nil
}

func (f *fakeManager) SetTenants(_ context.Context, specs []tenants.TenantSpec) error {
	if f.setTenants != nil {
		return f.setTenants(specs)
	}
	return nil
}

func (f *fakeManager) PutTenant(ctx context.Context, spec tenants.TenantSpec) error {
	if f.auditedBy != nil {
		f.auditedBy(pool.CallerOf(ctx))
	}
	if f.putTenant != nil {
		return f.putTenant(spec)
	}
	return nil
}

func (f *fakeManager) DeleteTenant(_ context.Context, name string) error {
	if f.deleteTenant != nil {
		return f.deleteTenant(name)
	}
	return nil
}

func (f *fakeManager) VolumePlacement(key types.PoolKey, tenant string, names []string) (bool, error) {
	f.gotTenant = tenant
	if f.volumePlacement == nil {
		return true, nil
	}
	return f.volumePlacement(key, tenant, names)
}

func (f *fakeManager) Volumes(tenant string, holders map[string]int) []types.VolumeInfo {
	f.gotTenant = tenant
	if f.volumeCatalog == nil {
		return nil
	}
	return f.volumeCatalog(tenant, holders)
}

func (f *fakeManager) Sandboxes(tenant, claimRef string, metadata types.Metadata, after string, limit int) []pool.SandboxSummary {
	f.gotTenant = tenant
	f.gotMetadata = metadata
	f.gotSandboxPage = [2]string{after, strconv.Itoa(limit)}
	if f.sandboxIndex == nil {
		return nil
	}
	return f.sandboxIndex(tenant, claimRef)
}

func (f *fakeManager) Sandbox(id string) (pool.SandboxSummary, bool) {
	if f.sandboxByID == nil {
		return pool.SandboxSummary{}, false
	}
	return f.sandboxByID(id)
}

func (f *fakeManager) Stats(context.Context, string) (pool.SandboxStats, bool) {
	return pool.SandboxStats{}, false
}

func (f *fakeManager) AllStats(ctx context.Context) ([]pool.SandboxStats, error) {
	if f.allStats != nil {
		return f.allStats(ctx)
	}
	return nil, nil
}

func (f *fakeManager) SetInstanceMetadata(_ context.Context, id string, doc []byte) error {
	if f.setInstanceMetadata == nil {
		return nil
	}
	return f.setInstanceMetadata(id, doc)
}

func (f *fakeManager) SetTun(_ context.Context, id string, enabled *bool, profile *string) error {
	if f.setTun == nil {
		return nil
	}
	return f.setTun(id, enabled, profile)
}

func (f *fakeManager) SetEgressLimit(_ context.Context, id string, l types.EgressLimit) error {
	if f.setEgressLimit == nil {
		return nil
	}
	return f.setEgressLimit(id, l)
}

func (f *fakeManager) SetCPUWeight(_ context.Context, id string, weight int) error {
	if f.setCPUWeight == nil {
		return nil
	}
	return f.setCPUWeight(id, weight)
}

func (f *fakeManager) Resize(context.Context, string, types.Size) error { return nil }

func (f *fakeManager) SetBalloon(_ context.Context, id, target string) (types.VMBalloon, error) {
	if f.setBalloon == nil {
		return types.VMBalloon{}, nil
	}
	return f.setBalloon(id, target)
}

func (f *fakeManager) TunStats() (tunnet.Stats, bool) {
	return tunnet.Stats{}, false
}

func (f *fakeManager) Wake(_ context.Context, id string, cred pool.Cred) error {
	if f.wake == nil {
		return nil
	}
	return f.wake(id, credToken(cred))
}

func (f *fakeManager) Audit(ctx context.Context, id string, line []byte) {
	if f.audited != nil {
		f.audited(id, line)
	}
	if f.auditedBy != nil {
		f.auditedBy(pool.CallerOf(ctx))
	}
}

func (f *fakeManager) AuditEnabled() bool {
	return f.audited != nil || f.auditedBy != nil || f.tokenRead != nil
}

func (f *fakeManager) AuditTokenRead(ctx context.Context, id string) {
	if f.tokenRead != nil {
		f.tokenRead(id, pool.CallerOf(ctx))
	}
}

func (f *fakeManager) Checkpoint(_ context.Context, id string, cred pool.Cred, name, tenant string) (types.Checkpoint, error) {
	f.gotTenant, f.gotCred = tenant, cred
	if f.checkpoint == nil {
		return types.Checkpoint{}, pool.ErrUnknownSandbox
	}
	return f.checkpoint(id, credToken(cred), name)
}

func (f *fakeManager) ClaimCheckpoint(_ context.Context, ckptID string, o pool.ClaimOptions) (*types.Sandbox, error) {
	f.record(o)
	if f.claimCheckpoint == nil {
		return nil, pool.ErrUnknownCheckpoint
	}
	return f.claimCheckpoint(ckptID)
}

func (f *fakeManager) ClaimCheckpointHeal(_ context.Context, ckptID string, o pool.ClaimOptions) (*types.Sandbox, error) {
	f.record(o)
	f.healCalls++
	if f.healCheckpoint == nil {
		return nil, pool.ErrUnknownCheckpoint
	}
	return f.healCheckpoint(ckptID)
}

func (f *fakeManager) Checkpoints(_ context.Context, tenant string) ([]types.Checkpoint, error) {
	f.gotTenant = tenant
	return nil, nil
}

func (f *fakeManager) DeleteCheckpoint(_ context.Context, ckptID, tenant string, scope pool.DeleteScope) error {
	f.gotTenant = tenant
	f.gotNoForward = scope == pool.DeleteLocal
	if f.deleteCheckpoint == nil {
		return pool.ErrUnknownCheckpoint
	}
	return f.deleteCheckpoint(ckptID)
}

func (f *fakeManager) SetPools(_ context.Context, pools []config.PoolSpec) error {
	if f.setPools == nil {
		return nil
	}
	return f.setPools(pools)
}

func (f *fakeManager) Info() ([]pool.PoolInfo, pool.Gauges) {
	return f.infoPools, pool.Gauges{Draining: f.draining, Cordoned: f.cordoned, Evacuating: f.evacuateLeft, MemoryLow: f.memoryLow, AnonBytes: f.anonBytes}
}

func (f *fakeManager) Templates() []pool.TemplateInfo { return f.infoTemplates }

func (f *fakeManager) Move(_ context.Context, id, addr string, maxDowntime time.Duration) (pool.MoveResult, error) {
	return f.move(id, addr, maxDowntime)
}

func (f *fakeManager) AdmitMove(context.Context, string, pool.MoveAdmission) (string, error) {
	return "", nil
}

func (f *fakeManager) ReceiveMoveRound(string, io.Reader) error { return nil }

func (f *fakeManager) CommitMove(context.Context, string, []byte, int64) error { return nil }

func (f *fakeManager) DropMove(string) {}

func (f *fakeManager) SetTemplateLabels(_ context.Context, key types.PoolKey, labels types.Metadata, tenant, digest string) error {
	f.labeled = append(f.labeled, fmt.Sprintf("%s %s %v %q", key.Template, key.Size, labels, tenant))
	f.gotDigest = digest
	return f.labelErr
}

func (f *fakeManager) SetEnv(_ context.Context, id string, env types.Env, tenant string) error {
	f.envSet = append(f.envSet, fmt.Sprintf("%s %d %q", id, len(env), tenant))
	return f.envErr
}

func (f *fakeManager) PatchEnv(_ context.Context, id string, patch types.EnvPatch, tenant string) error {
	names := slices.Sorted(maps.Keys(patch))
	f.envPatched = append(f.envPatched, fmt.Sprintf("%s %v %q", id, names, tenant))
	f.gotPatch = patch
	return f.envErr
}

func (f *fakeManager) Env(_, tenant string) (types.Env, error) {
	f.gotTenant = tenant
	return f.env, f.envErr
}

func (f *fakeManager) Drain(context.Context) { f.draining = true }

func (f *fakeManager) Evacuate(context.Context) { f.draining, f.evacuated = true, true }

func (f *fakeManager) Undrain() { f.draining = false }

func (f *fakeManager) Cordon(context.Context) error {
	if f.cordonErr == nil {
		f.cordoned = true
	}
	return f.cordonErr
}

func (f *fakeManager) Uncordon(context.Context) error {
	if f.cordonErr == nil {
		f.cordoned = false
	}
	return f.cordonErr
}

func (f *fakeManager) FetchCheckpoint(_ context.Context, _ string) (string, []byte, func(), error) {
	if f.ckptDir == "" {
		return "", nil, nil, pool.ErrUnknownCheckpoint
	}
	return f.ckptDir, []byte(`{"id":"ck_00000000000000aa"}`), func() {}, nil
}

func (f *fakeManager) HasCheckpoint(_ context.Context, ckptID string) bool {
	return f.hasCheckpoint[ckptID]
}

func (f *fakeManager) record(o pool.ClaimOptions) {
	f.gotTenant = o.Tenant
	f.gotClaimRef = o.ClaimRef
	f.gotMetadata = o.Metadata
	f.gotEnv = o.Env
	f.gotOnExpire = o.OnExpire
	f.gotNoEgress = o.NoEgress
	f.gotCPUWeight = o.CPUWeight
}

type fakeDialer struct {
	dial func(ctx context.Context, sock string) (net.Conn, error)
}

func (f *fakeDialer) DialSilkd(ctx context.Context, sock string) (net.Conn, error) {
	if f.dial == nil {
		c, _ := net.Pipe()
		return c, nil
	}
	return f.dial(ctx, sock)
}

func (f *fakeDialer) KillSilkd(ctx context.Context, sock string, pid uint32) error {
	guest, err := f.DialSilkd(ctx, sock)
	if err != nil {
		return err
	}
	defer closeOnCancel(ctx, guest)()
	frame, _ := wire.EncodeRequest(wire.Kill{PID: pid})
	if _, err = guest.Write(append(frame, '\n')); err != nil {
		return err
	}
	sc := wire.NewFrameScanner(guest)
	if !sc.Scan() {
		return cmp.Or(sc.Err(), io.ErrUnexpectedEOF)
	}
	reply, err := wire.DecodeResponse(sc.Bytes())
	if err != nil {
		return err
	}
	if silkdErr, ok := reply.(*wire.ErrorResp); ok && silkdErr.Kind != wire.KindNotFound {
		return silkdErr
	}
	return nil
}

type fakePlacer struct {
	addrs                []string
	owners               []string
	poolPeers            []string
	ownersByProbe        map[string][]string
	volumeCandidates     []string
	volumeOwners         []string
	templateVolumeOwners []string
	volumeHolders        map[string]int
	candidateCalls       int
	volumeCandidateCalls int
	volumeCandidateNames []string
	volumeOwnerCalls     int
	templateOwnerCalls   int
	templateVolumeCalls  int
}

func (f *fakePlacer) Candidates(string) []string {
	f.candidateCalls++
	return f.addrs
}

func (f *fakePlacer) PoolPeers(string) []string { return f.poolPeers }

func (f *fakePlacer) VolumeCandidates(_ string, names []string) []string {
	f.volumeCandidateCalls++
	f.volumeCandidateNames = slices.Clone(names)
	return f.volumeCandidates
}

func (f *fakePlacer) TemplateOwners(probe string) []string {
	f.templateOwnerCalls++
	if f.ownersByProbe != nil {
		return f.ownersByProbe[probe]
	}
	return f.owners
}

func (f *fakePlacer) VolumeOwners([]string) []string {
	f.volumeOwnerCalls++
	return f.volumeOwners
}

func (f *fakePlacer) TemplateVolumeOwners(probe string, _ []string) []string {
	f.templateVolumeCalls++
	if f.ownersByProbe != nil {
		return f.ownersByProbe[probe]
	}
	return f.templateVolumeOwners
}

func (f *fakePlacer) VolumeHolders() map[string]int { return f.volumeHolders }
func (f *fakePlacer) PeerAddrs() []string           { return f.addrs }
func (f *fakePlacer) ClientAddr(addr string) string { return addr }
func (f *fakePlacer) ConfigMismatches() int         { return 0 }

type fakeProber struct {
	owners    []string
	forgotten []string
}

func (f *fakeProber) Owners(context.Context, string) []string { return f.owners }
func (f *fakeProber) Forget(id string)                        { f.forgotten = append(f.forgotten, id) }

func assertVolumeClaimResponse(t *testing.T, body io.Reader, wantRedirect string, wantRequirePromoted bool) {
	t.Helper()
	got := decodeJSON[ClaimResponse](t, body)
	if wantRedirect != "" {
		if !slices.Equal(got.Redirect, []string{wantRedirect}) {
			t.Errorf("redirect=%v, want [%s]", got.Redirect, wantRedirect)
		}
		if got.RequirePromoted != wantRequirePromoted {
			t.Errorf("require_promoted=%v, want %v", got.RequirePromoted, wantRequirePromoted)
		}
		return
	}
	if got.ID == "" || len(got.Redirect) != 0 {
		t.Errorf("response=%+v, want local claim", got)
	}
}

func newTestServer(t *testing.T, apiToken string, mgr Manager, dialer Dialer) *httptest.Server {
	t.Helper()
	return newTenantTestServer(t, apiToken, nil, mgr, dialer)
}

func newTenantTestServer(t *testing.T, apiToken string, specs []tenants.TenantSpec, mgr Manager, dialer Dialer) *httptest.Server {
	t.Helper()
	if dialer == nil {
		dialer = &fakeDialer{}
	}
	if fm, ok := mgr.(*fakeManager); ok {
		fm.tenants = specs
	}
	return serveTestServer(t, New(apiToken, "node:7777", mgr, dialer, nil, nil, nil, nil))
}

func pipeDialer(guest guestFunc) *fakeDialer {
	return &fakeDialer{dial: func(context.Context, string) (net.Conn, error) {
		relayEnd, guestEnd := net.Pipe()
		go guest(guestEnd)
		return relayEnd, nil
	}}
}

func newProbeAuthTestServer(t *testing.T, mgr Manager, probeKey []byte) *httptest.Server {
	t.Helper()
	return serveTestServer(t, New("", "node:7777", mgr, &fakeDialer{}, nil, nil, probeKey, nil))
}

func newMeshTestServer(t *testing.T, apiToken string, mgr Manager, placer Placer, prober CheckpointProber) *httptest.Server {
	t.Helper()
	return serveTestServer(t, New(apiToken, "node-a:7777", mgr, &fakeDialer{}, placer, prober, nil, nil))
}

func newProberTestServer(t *testing.T, apiToken string, mgr Manager, prober CheckpointProber) *httptest.Server {
	t.Helper()
	return newMeshTestServer(t, apiToken, mgr, nil, prober)
}

func serveTestServer(t *testing.T, srv *Server) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() {
		ts.Close()
		srv.CloseRelays(context.Background())
	})
	return ts
}

func doReq(t *testing.T, method, url, token, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	return resp
}

func postJSON(t *testing.T, url, token, body string) *http.Response {
	t.Helper()
	return doReq(t, http.MethodPost, url, token, body)
}

func await[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
		var zero T
		return zero
	}
}

func scrapeMetrics(t *testing.T, base string) string {
	t.Helper()
	_, raw := bodyOf(t, http.MethodGet, base+"/metrics", "", "")
	return string(raw)
}

func statusOf(t *testing.T, method, url, token, body string) int {
	t.Helper()
	resp := doReq(t, method, url, token, body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

func bodyOf(t *testing.T, method, url, token, body string) (int, []byte) {
	t.Helper()
	resp := doReq(t, method, url, token, body)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, out
}

func replyOf[T any](t *testing.T, method, url, token, body string) (int, T) {
	t.Helper()
	resp := doReq(t, method, url, token, body)
	defer resp.Body.Close()
	return resp.StatusCode, decodeJSON[T](t, resp.Body)
}

func decodeJSON[T any](t *testing.T, r io.Reader) T {
	t.Helper()
	var v T
	if err := json.UnmarshalRead(r, &v); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return v
}

func credToken(cred pool.Cred) string {
	if cred.Operator {
		return ""
	}
	return cred.Token
}
