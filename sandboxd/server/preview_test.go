package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cocoonstack/sandbox/sandboxd/pool"
)

func TestPreviewTokenVerifiesOnlyUntamperedUnderItsSecret(t *testing.T) {
	ps := NewPreviewServer("secret", "https://preview.example.com", "node:7777", &fakePreviewMgr{})
	token := mintToken(ps, "sb_1", 8080, time.Hour)

	claims, ok := ps.verify(token)
	if !ok || claims.ID != "sb_1" || claims.Port != 8080 || claims.Owner != "node:7777" {
		t.Fatalf("verify %+v ok=%v", claims, ok)
	}
	if url := ps.Mint("sb_1", 8080, time.Hour); !strings.HasPrefix(url, "https://preview.example.com/p/") {
		t.Errorf("url %q, want public preview base", url)
	}
	if _, ok := ps.verify(token + "x"); ok {
		t.Error("tampered token verified")
	}
	if _, ok := NewPreviewServer("other-secret", "https://preview.example.com", "node:7777", &fakePreviewMgr{}).verify(token); ok {
		t.Error("token verified under the wrong secret")
	}
}

func TestPreviewRejectsExpired(t *testing.T) {
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{})
	token := mintToken(ps, "sb_1", 8080, -time.Second)
	if _, ok := ps.verify(token); ok {
		t.Error("expired token verified")
	}
}

func TestPreviewProxiesToGuest(t *testing.T) {
	guestAddr := newGuestServer(t, func(r *http.Request) string { return "guest saw " + r.URL.EscapedPath() })

	dialed := 0
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{
		dial: func(id string, port uint16) (net.Conn, error) {
			dialed++
			if id != "sb_1" || port != 8080 {
				t.Errorf("dial %s:%d", id, port)
			}
			return net.Dial("tcp", guestAddr)
		},
	})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)

	token := mintToken(ps, "sb_1", 8080, time.Hour)
	for _, tt := range []struct{ prefix, path string }{
		{"/p/", "/hello/world"},
		{"/p/", "/repo/a%2Fb/tree"},
		{"/%70/", "/repo/a%2Fb/tree"},
	} {
		resp, err := http.Get(ts.URL + tt.prefix + token + tt.path)
		if err != nil {
			t.Fatalf("get %s: %v", tt.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(body) != "guest saw "+tt.path {
			t.Errorf("%s%s: body %q, want the guest to see %s verbatim", tt.prefix, tt.path, body, tt.path)
		}
		if got := resp.Header.Get("Service-Worker-Allowed"); got != "" {
			t.Errorf("%s%s: Service-Worker-Allowed %q reached the browser", tt.prefix, tt.path, got)
		}
	}
	if dialed != 3 {
		t.Errorf("dialed %d times, want one per request", dialed)
	}
}

func TestPreviewAnswersTheStatusOfAFailedDial(t *testing.T) {
	for _, tt := range []struct {
		name      string
		dialErr   error
		status    int
		wantRetry bool
	}{
		{"gone sandbox", net.ErrClosed, http.StatusBadGateway, false},
		{"released sandbox", pool.ErrUnknownSandbox, http.StatusNotFound, false},
		{pool.ErrLeaseLost.Error(), pool.ErrLeaseLost, http.StatusServiceUnavailable, true},
		{pool.ErrEvacuating.Error(), pool.ErrEvacuating, http.StatusServiceUnavailable, true},
		{pool.ErrReplaced.Error(), pool.ErrReplaced, http.StatusServiceUnavailable, true},
		{"quota", fmt.Errorf("wake sb_1: %w", pool.ErrQuota), http.StatusTooManyRequests, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{
				dial: func(string, uint16) (net.Conn, error) { return nil, tt.dialErr },
			})
			ts := httptest.NewServer(ps.Handler())
			t.Cleanup(ts.Close)
			token := mintToken(ps, "sb_1", 3000, time.Hour)

			resp, err := http.Get(ts.URL + "/p/" + token + "/")
			if err != nil {
				t.Fatalf("get: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tt.status {
				t.Errorf("status %d, want %d", resp.StatusCode, tt.status)
			}
			if tt.wantRetry && resp.Header.Get("Retry-After") == "" {
				t.Error("no Retry-After on a 503, want a retry hint")
			}
		})
	}
}

func TestPreviewRelaysAWholeReplyWhenTheGuestAnswersBeforeTheUploadEnds(t *testing.T) {
	reply := strings.Repeat("r", 256<<10)
	answered := make(chan struct{})
	guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.EnableFullDuplex()
		w.Header().Set("Content-Length", strconv.Itoa(len(reply)))
		w.WriteHeader(http.StatusOK)
		_ = rc.Flush()
		close(answered)
		_, _ = io.WriteString(w, reply)
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	t.Cleanup(guest.Close)
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) { return net.Dial("tcp", guest.Listener.Addr().String()) },
	})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)
	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial preview: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	upload := strings.Repeat("u", 16<<10)
	if _, err = fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\nContent-Length: %d\r\n\r\n%s", mintToken(ps, "sb_1", 8080, time.Hour), len(upload), upload[:1<<10]); err != nil {
		t.Fatalf("write the request head: %v", err)
	}
	<-answered
	for part := range slices.Chunk([]byte(upload[1<<10:]), 5<<10) {
		time.Sleep(20 * time.Millisecond)
		if _, err = conn.Write(part); err != nil {
			t.Fatalf("write the rest of the upload: %v", err)
		}
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if body, err := io.ReadAll(resp.Body); err != nil || len(body) != len(reply) {
		t.Errorf("browser read %d of %d reply bytes, err %v; want the whole reply", len(body), len(reply), err)
	}
}

func TestPreviewRechecksClaimForEveryRequest(t *testing.T) {
	guestAddr := newGuestServer(t, func(*http.Request) string { return "guest" })

	var live atomic.Bool
	var dials atomic.Int32
	live.Store(true)
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) {
			dials.Add(1)
			if !live.Load() {
				return nil, net.ErrClosed
			}
			return net.Dial("tcp", guestAddr)
		},
	})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)
	url := ts.URL + "/p/" + mintToken(ps, "sb_1", 8080, time.Hour) + "/"

	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp.StatusCode)
	}

	live.Store(false)
	resp, err = http.Get(url)
	if err != nil {
		t.Fatalf("get after release: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status after release = %d, want 502", resp.StatusCode)
	}
	if got := dials.Load(); got != 2 {
		t.Errorf("PreviewDial calls = %d, want one per request", got)
	}
}

func TestPreviewForwardsToOwner(t *testing.T) {
	guestAddr := newGuestServer(t, func(r *http.Request) string {
		return fmt.Sprintf("guest saw %s host %s forwarded %q", r.URL.Path, r.Host, r.Header.Get(forwardedHeader))
	})

	owner := httptest.NewUnstartedServer(nil)
	ownerAddr := owner.Listener.Addr().String()
	ownerPS := NewPreviewServer("secret", "https://preview.example.com", ownerAddr, &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) { return net.Dial("tcp", guestAddr) },
	})
	ownerSrv := New("", ownerAddr, &fakeManager{}, &fakeDialer{}, nil, nil, nil, ownerPS)
	owner.Config.Handler = ownerSrv.Handler()
	owner.Start()
	t.Cleanup(func() { owner.Close(); ownerSrv.CloseRelays(context.Background()) })

	token := mintToken(ownerPS, "sb_1", 8080, time.Hour)
	entry := NewPreviewServer("secret", "https://preview.example.com", "entry:7777", &fakePreviewMgr{})
	ts := httptest.NewServer(entry.Handler())
	t.Cleanup(ts.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/p/"+token+"/via-owner", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Host = "preview.example.com"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if want := `guest saw /via-owner host preview.example.com forwarded ""`; string(body) != want {
		t.Errorf("body %q, want %q: the forward keeps the browser's Host and its own header stays off the guest", body, want)
	}
}

func TestPreviewServesAHeldClaimUnderAStaleOwnerName(t *testing.T) {
	guestAddr := newGuestServer(t, func(r *http.Request) string { return "guest saw " + r.URL.Path })
	ps := NewPreviewServer("secret", "https://preview.example.com", "renamed:7777", &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) { return net.Dial("tcp", guestAddr) },
		held: map[string]bool{"sb_1": true},
	})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)

	minter := NewPreviewServer("secret", "https://preview.example.com", "old:7777", &fakePreviewMgr{})
	resp, err := http.Get(ts.URL + "/p/" + mintToken(minter, "sb_1", 8080, time.Hour) + "/x")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "guest saw /x" {
		t.Errorf("body %q, want the held claim served locally despite the old owner name", body)
	}
}

func TestPreviewForwardStopsAfterOneHop(t *testing.T) {
	entry := httptest.NewUnstartedServer(nil)
	entryAddr := entry.Listener.Addr().String()
	ps := NewPreviewServer("secret", "https://preview.example.com", "renamed:7777", &fakePreviewMgr{})
	entry.Config.Handler = ps.Handler()
	entry.Start()
	t.Cleanup(entry.Close)

	minter := NewPreviewServer("secret", "https://preview.example.com", entryAddr, &fakePreviewMgr{})
	resp, err := http.Get(entry.URL + "/p/" + mintToken(minter, "sb_1", 8080, time.Hour) + "/x")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadGateway || !strings.Contains(string(body), "not this node") {
		t.Errorf("status %d body %q, want one forward hop then 502", resp.StatusCode, body)
	}
}

type fakePreviewMgr struct {
	dial func(id string, port uint16) (net.Conn, error)
	held map[string]bool
}

func (f *fakePreviewMgr) PreviewDial(_ context.Context, id string, port uint16) (net.Conn, error) {
	return f.dial(id, port)
}

func (f *fakePreviewMgr) Sandbox(id string) (pool.SandboxSummary, bool) {
	return pool.SandboxSummary{ID: id}, f.held[id]
}

func newGuestServer(t *testing.T, body func(r *http.Request) string) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Service-Worker-Allowed", "/")
		_, _ = io.WriteString(w, body(r))
	}))
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://")
}

func mintToken(ps *PreviewServer, id string, port uint16, ttl time.Duration) string {
	_, token, _ := strings.Cut(ps.Mint(id, port, ttl), "/p/")
	return strings.TrimSuffix(token, "/")
}
