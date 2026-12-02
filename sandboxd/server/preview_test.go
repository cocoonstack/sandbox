package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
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

func TestPreviewRelaysAWholeReplyWhenTheGuestAnswersBeforeTheUploadEnds(t *testing.T) {
	reply := strings.Repeat("r", 256<<10)
	for _, tt := range []struct {
		name  string
		front previewFront
	}{
		{"on the owner", newPreviewFront},
		{"through a forward hop", newForwardingFront},
	} {
		t.Run(tt.name, func(t *testing.T) {
			answered := make(chan struct{})
			token, ts := tt.front(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rc := http.NewResponseController(w)
				_ = rc.EnableFullDuplex()
				w.Header().Set("Content-Length", strconv.Itoa(len(reply)))
				w.WriteHeader(http.StatusOK)
				_ = rc.Flush()
				close(answered)
				_, _ = io.WriteString(w, reply)
				_, _ = io.Copy(io.Discard, r.Body)
			}))
			conn := dialPreview(t, ts, 10*time.Second)
			upload := strings.Repeat("u", 16<<10)
			startUpload(t, conn, token, len(upload), upload[:1<<10])
			select {
			case <-answered:
			case <-time.After(10 * time.Second):
				t.Fatal("the guest never answered the upload")
			}
			for part := range slices.Chunk([]byte(upload[1<<10:]), 5<<10) {
				time.Sleep(20 * time.Millisecond)
				if _, err := conn.Write(part); err != nil {
					t.Fatalf("write the rest of the upload: %v", err)
				}
			}
			if r := readPreviewReply(t, bufio.NewReader(conn)); len(r.body) != len(reply) || r.err != nil || !r.close {
				t.Errorf("browser read %d of %d reply bytes, err %v, Connection: close %t; want the whole reply and a close", len(r.body), len(reply), r.err, r.close)
			}
		})
	}
}

func TestPreviewGivesAClientThatStopsSendingAtAnEarlyChunkedAnswerTheWholeReply(t *testing.T) {
	token, ts := newPreviewFront(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.EnableFullDuplex()
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "nope")
		_ = rc.Flush()
	}))
	conn := dialPreview(t, ts, 3*time.Second)
	upload := strings.Repeat("u", 16<<10)
	startUpload(t, conn, token, len(upload), upload[:1<<10])
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		for part := range slices.Chunk([]byte(upload[1<<10:]), 1<<10) {
			if stop.Load() {
				return
			}
			time.Sleep(5 * time.Millisecond)
			if _, err := conn.Write(part); err != nil {
				return
			}
		}
	})
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	stop.Store(true)
	wg.Wait()
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "nope" {
		t.Errorf("browser that stopped sending read %q, err %v; want the whole reply", body, err)
	}
}

func TestPreviewRelaysTheGuestsOwnAnswerToAnExpectContinueUpload(t *testing.T) {
	upload := strings.Repeat("u", 16<<10)
	for _, guest := range []struct {
		name   string
		answer http.HandlerFunc
		client func(*testing.T, net.Conn, *bufio.Reader)
	}{
		{
			"refused",
			func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, "who")
			},
			func(t *testing.T, conn net.Conn, br *bufio.Reader) {
				if r := readPreviewReply(t, br); r.status != http.StatusUnauthorized || r.body != "who" || r.err != nil || !r.close {
					t.Fatalf("first reply %d %q, read error %v, Connection: close %t; want the whole 401 with no 100 before it and a close", r.status, r.body, r.err, r.close)
				}
				if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatalf("close the write side: %v", err)
				}
				if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
					t.Errorf("read after the reply: %v; want io.EOF from a closed connection", err)
				}
			},
		},
		{
			"accepted",
			func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				_, _ = fmt.Fprintf(w, "got %d", len(body))
			},
			func(t *testing.T, conn net.Conn, br *bufio.Reader) {
				if r := readPreviewReply(t, br); r.status != http.StatusContinue {
					t.Fatalf("first reply %d, want 100 before the body is sent", r.status)
				}
				if _, err := io.WriteString(conn, upload); err != nil {
					t.Fatalf("write the upload: %v", err)
				}
				r := readPreviewReply(t, br)
				for r.status == http.StatusContinue {
					r = readPreviewReply(t, br)
				}
				if want := fmt.Sprintf("got %d", len(upload)); r.status != http.StatusOK || r.body != want || r.err != nil || r.close {
					t.Errorf("reply %d %q, read error %v, Connection: close %t; want 200 %q and the connection kept", r.status, r.body, r.err, r.close, want)
				}
			},
		},
	} {
		for _, front := range []struct {
			name string
			open previewFront
		}{
			{"on the owner", newPreviewFront},
			{"through a forward hop", newForwardingFront},
		} {
			t.Run(guest.name+" "+front.name, func(t *testing.T) {
				token, ts := front.open(t, guest.answer)
				conn := dialPreview(t, ts, 5*time.Second)
				if _, err := fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n", token, len(upload)); err != nil {
					t.Fatalf("write the request head: %v", err)
				}
				guest.client(t, conn, bufio.NewReader(conn))
			})
		}
	}
}

func TestPreviewConnectionServesTheNextRequestAfterAFullySentUpload(t *testing.T) {
	upload := strings.Repeat("u", 16<<10)
	for _, tt := range []struct {
		name, framing, body string
	}{
		{"a declared length", fmt.Sprintf("Content-Length: %d", len(upload)), upload},
		{"a chunked upload", "Transfer-Encoding: chunked", fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", len(upload), upload)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token, ts := newPreviewFront(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				_, _ = fmt.Fprintf(w, "%s %d", r.Method, len(body))
			}))
			conn := dialPreview(t, ts, 10*time.Second)
			br := bufio.NewReader(conn)
			if _, err := fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\n%s\r\n\r\n%s", token, tt.framing, tt.body); err != nil {
				t.Fatalf("write the upload: %v", err)
			}
			if r := readPreviewReply(t, br); r.status != http.StatusOK || r.body != fmt.Sprintf("POST %d", len(upload)) || r.err != nil || r.close {
				t.Fatalf("upload reply %d %q, read error %v, Connection: close %t; want the whole upload seen and the connection kept", r.status, r.body, r.err, r.close)
			}
			if _, err := fmt.Fprintf(conn, "GET /p/%s/next HTTP/1.1\r\nHost: preview\r\n\r\n", token); err != nil {
				t.Fatalf("write the next request: %v", err)
			}
			if r := readPreviewReply(t, br); r.status != http.StatusOK || r.body != "GET 0" || r.err != nil || r.close {
				t.Errorf("next request on the connection got %d %q, read error %v, Connection: close %t; want 200 GET 0 and the connection kept", r.status, r.body, r.err, r.close)
			}
		})
	}
}

func TestPreview502BeforeTheUploadEndsAnnouncesTheClose(t *testing.T) {
	for _, tt := range []struct {
		name      string
		front     func(*testing.T) (string, *httptest.Server)
		uploading bool
		body      string
	}{
		{"an upload in progress", newDialFailingFront, true, "preview target unreachable"},
		{"no body", newDialFailingFront, false, "preview target unreachable"},
		{"an upload in progress through a forward hop", newUnreachableOwnerFront, true, "owner node unreachable"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token, ts := tt.front(t)
			conn := dialPreview(t, ts, 3*time.Second)
			if tt.uploading {
				startUpload(t, conn, token, 64<<10, strings.Repeat("u", 1<<10))
			} else if _, err := fmt.Fprintf(conn, "GET /p/%s/ HTTP/1.1\r\nHost: preview\r\n\r\n", token); err != nil {
				t.Fatalf("write the request: %v", err)
			}
			if r := readPreviewReply(t, bufio.NewReader(conn)); r.status != http.StatusBadGateway || !strings.Contains(r.body, tt.body) || r.close != tt.uploading {
				t.Errorf("reply %d %q, Connection: close %t; want a 502 %q with Connection: close %t", r.status, r.body, r.close, tt.body, tt.uploading)
			}
		})
	}
}

func TestPreviewGivesAPoolingClientTheWholeEarlyRefusalAndItsNextRequest(t *testing.T) {
	token, ts := newPreviewFront(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "ok")
			return
		}
		rc := http.NewResponseController(w)
		_ = rc.EnableFullDuplex()
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "nope")
		_ = rc.Flush()
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second}

	pr, pw := io.Pipe()
	var wg sync.WaitGroup
	wg.Go(func() {
		chunk := strings.Repeat("u", 1<<10)
		for range 64 {
			time.Sleep(5 * time.Millisecond)
			if _, err := io.WriteString(pw, chunk); err != nil {
				return
			}
		}
		_ = pw.Close()
	})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/p/"+token+"/up", pr)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	_ = pr.Close()
	wg.Wait()
	if resp.StatusCode != http.StatusForbidden || string(body) != "nope" || err != nil {
		t.Errorf("upload reply %d %q, err %v; want the whole 403", resp.StatusCode, body, err)
	}

	resp, err = client.Get(ts.URL + "/p/" + token + "/next")
	if err != nil {
		t.Fatalf("next request: %v", err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK || string(body) != "ok" || err != nil {
		t.Errorf("next request got %d %q, err %v; want 200 ok", resp.StatusCode, body, err)
	}
}

func TestPreviewRelaysAnUpgradedConnectionBothWays(t *testing.T) {
	token, ts := newPreviewFront(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "websocket" {
			http.Error(w, "want an upgrade", http.StatusBadRequest)
			return
		}
		conn, brw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
			return
		}
		_, _ = io.Copy(conn, brw)
	}))
	conn := dialPreview(t, ts, 10*time.Second)
	if _, err := fmt.Fprintf(conn, "GET /p/%s/ws HTTP/1.1\r\nHost: preview\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n", token); err != nil {
		t.Fatalf("write the upgrade: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read the upgrade reply: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade status %d, want 101", resp.StatusCode)
	}
	if _, err = io.WriteString(conn, "ping"); err != nil {
		t.Fatalf("write after the upgrade: %v", err)
	}
	echo := make([]byte, 4)
	if _, err = io.ReadFull(br, echo); err != nil || string(echo) != "ping" {
		t.Errorf("echo %q, err %v; want ping back through the upgraded connection", echo, err)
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

type previewFront func(*testing.T, http.Handler) (string, *httptest.Server)

func newPreviewFront(t *testing.T, guest http.Handler) (string, *httptest.Server) {
	t.Helper()
	gs := httptest.NewServer(guest)
	t.Cleanup(gs.Close)
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) { return net.Dial("tcp", gs.Listener.Addr().String()) },
	})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)
	return mintToken(ps, "sb_1", 8080, time.Hour), ts
}

func newForwardingFront(t *testing.T, guest http.Handler) (string, *httptest.Server) {
	t.Helper()
	gs := httptest.NewServer(guest)
	t.Cleanup(gs.Close)
	owner := httptest.NewUnstartedServer(nil)
	ownerPS := NewPreviewServer("secret", "node:9000", owner.Listener.Addr().String(), &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) { return net.Dial("tcp", gs.Listener.Addr().String()) },
	})
	owner.Config.Handler = ownerPS.Handler()
	owner.Start()
	t.Cleanup(owner.Close)
	ts := httptest.NewServer(NewPreviewServer("secret", "node:9000", "entry:7777", &fakePreviewMgr{}).Handler())
	t.Cleanup(ts.Close)
	return mintToken(ownerPS, "sb_1", 8080, time.Hour), ts
}

func newDialFailingFront(t *testing.T) (string, *httptest.Server) {
	t.Helper()
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{
		dial: func(string, uint16) (net.Conn, error) { return nil, net.ErrClosed },
	})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)
	return mintToken(ps, "sb_1", 8080, time.Hour), ts
}

func newUnreachableOwnerFront(t *testing.T) (string, *httptest.Server) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	owner := ln.Addr().String()
	_ = ln.Close()
	ts := httptest.NewServer(NewPreviewServer("secret", "node:9000", "entry:7777", &fakePreviewMgr{}).Handler())
	t.Cleanup(ts.Close)
	return mintToken(NewPreviewServer("secret", "node:9000", owner, &fakePreviewMgr{}), "sb_1", 8080, time.Hour), ts
}

func dialPreview(t *testing.T, ts *httptest.Server, timeout time.Duration) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial preview: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(timeout))
	return conn
}

func startUpload(t *testing.T, conn net.Conn, token string, length int, first string) {
	t.Helper()
	if _, err := fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\nContent-Length: %d\r\n\r\n%s", token, length, first); err != nil {
		t.Fatalf("write the request head: %v", err)
	}
}

type previewReply struct {
	status int
	body   string
	err    error
	close  bool
}

func readPreviewReply(t *testing.T, br *bufio.Reader) previewReply {
	t.Helper()
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return previewReply{status: resp.StatusCode, body: string(body), err: err, close: resp.Close}
}
