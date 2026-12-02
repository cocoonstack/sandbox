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
	"os"
	"runtime"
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
			token, ts := tt.front(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rc := http.NewResponseController(w)
				_ = rc.EnableFullDuplex()
				w.Header().Set("Content-Length", strconv.Itoa(len(reply)))
				w.WriteHeader(http.StatusOK)
				_ = rc.Flush()
				_, _ = io.WriteString(w, reply)
				_ = rc.Flush()
				_, _ = io.Copy(io.Discard, r.Body)
			}))
			conn := dialPreview(t, ts, 10*time.Second)
			part := strings.Repeat("u", 1<<10)
			startUpload(t, conn, token, 1<<20, part)
			done := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				for range (1<<20)/len(part) - 2 {
					select {
					case <-done:
						return
					case <-time.After(5 * time.Millisecond):
					}
					if _, err := io.WriteString(conn, part); err != nil {
						return
					}
				}
			})
			r := readPreviewReply(t, bufio.NewReader(conn))
			close(done)
			wg.Wait()
			if len(r.body) != len(reply) || r.err != nil || !r.close {
				t.Errorf("browser read %d of %d reply bytes, err %v, Connection: close %t; want the whole reply and a close", len(r.body), len(reply), r.err, r.close)
			}
		})
	}
}

func TestPreviewGivesAClientTheWholeReplyWhenAPartOfItsUploadArrivesAfterTheGuestClosed(t *testing.T) {
	part := strings.Repeat("u", 1<<10)
	for _, tt := range []struct {
		name  string
		front func(*testing.T, previewDial) (string, *httptest.Server)
	}{
		{"on the owner", newPreviewFrontDial},
		{"through a forward hop", newForwardingFrontDial},
	} {
		t.Run(tt.name, func(t *testing.T) {
			answered, failed := make(chan struct{}), make(chan struct{})
			dial := dialGuest(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				conn, brw, err := http.NewResponseController(w).Hijack()
				if err != nil {
					return
				}
				defer conn.Close()
				if _, err := io.ReadFull(brw, make([]byte, len(part))); err != nil {
					return
				}
				if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nnope\r\n"); err != nil {
					return
				}
				close(answered)
				select {
				case <-failed:
				case <-t.Context().Done():
					return
				}
				time.Sleep(20 * time.Millisecond)
				_, _ = io.WriteString(conn, "0\r\n\r\n")
			}))
			token, ts := tt.front(t, func(id string, port uint16) (net.Conn, error) {
				conn, err := dial(id, port)
				if err != nil {
					return nil, err
				}
				return &guestGoneConn{Conn: conn, gone: answered, failed: failed}, nil
			})
			conn := dialPreview(t, ts, 5*time.Second)
			startUpload(t, conn, token, 16<<10, part)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatalf("read the reply head: %v", err)
			}
			defer resp.Body.Close()
			head := make([]byte, 4)
			if _, err := io.ReadFull(resp.Body, head); err != nil || string(head) != "nope" {
				t.Fatalf("first chunk %q, err %v; want nope", head, err)
			}
			if _, err := io.WriteString(conn, part); err != nil {
				t.Fatalf("write a late part: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
			if _, err := io.WriteString(conn, part); err != nil {
				t.Fatalf("write a late part: %v", err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			if rest, err := io.ReadAll(resp.Body); err != nil || len(rest) != 0 {
				t.Errorf("end of the reply after late parts of the upload: %q, err %v; want the last chunk within 2 s while the client keeps the connection open", rest, err)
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
	upload := strings.Repeat("u", 200<<10)
	startUpload(t, conn, token, len(upload), upload[:1<<10])
	var stop atomic.Bool
	var wg sync.WaitGroup
	var sent atomic.Int64
	sent.Store(1 << 10)
	wg.Go(func() {
		for part := range slices.Chunk([]byte(upload[1<<10:]), 1<<10) {
			if stop.Load() {
				return
			}
			time.Sleep(5 * time.Millisecond)
			n, err := conn.Write(part)
			sent.Add(int64(n))
			if err != nil {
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
	if sent.Load() == int64(len(upload)) {
		t.Fatalf("the client had sent its whole upload before the status arrived; the test needs a client that stops with part of it unsent")
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "nope" {
		t.Errorf("browser that stopped sending read %q, err %v; want the whole reply", body, err)
	}
}

func TestPreviewRelaysAnExpectContinueUploadTheGuestReads(t *testing.T) {
	upload := strings.Repeat("u", 16<<10)
	for _, tt := range []struct {
		name  string
		front previewFront
	}{
		{"on the owner", newPreviewFront},
		{"through a forward hop", newForwardingFront},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token, ts := tt.front(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				_, _ = fmt.Fprintf(w, "got %d", len(body))
			}))
			conn := dialPreview(t, ts, 5*time.Second)
			br := bufio.NewReader(conn)
			if _, err := fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n", token, len(upload)); err != nil {
				t.Fatalf("write the request head: %v", err)
			}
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
		})
	}
}

func TestPreviewClosesTheConnectionOfAnExpectUploadTheOwnerRefusedBeforeAskingForTheBody(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	t.Cleanup(func() { _ = ln.Close() })
	wg.Go(func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if _, err := http.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnope")
	})
	token := mintToken(NewPreviewServer("secret", "node:9000", ln.Addr().String(), &fakePreviewMgr{}), "sb_1", 8080, time.Hour)
	ts := httptest.NewServer(NewPreviewServer("secret", "node:9000", "entry:7777", &fakePreviewMgr{}).Handler())
	t.Cleanup(ts.Close)

	conn := dialPreview(t, ts, 5*time.Second)
	br := bufio.NewReader(conn)
	if _, err := fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n", token, 16<<10); err != nil {
		t.Fatalf("write the request head: %v", err)
	}
	if r := readPreviewReply(t, br); r.status != http.StatusForbidden || r.body != "nope" || r.err != nil || !r.close {
		t.Fatalf("reply %d %q, read error %v, Connection: close %t; want the whole 403 with no 100 before it and a close", r.status, r.body, r.err, r.close)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("read after the refusal: %v; want io.EOF without the client sending the body it was never asked for", err)
	}
}

func TestPreviewConnectionServesTheNextRequestAfterAFullySentUpload(t *testing.T) {
	upload := strings.Repeat("u", 16<<10)
	declared := fmt.Sprintf("Content-Length: %d", len(upload))
	for _, tt := range []struct {
		name, framing, body string
		front               previewFront
		expect              bool
	}{
		{"a declared length", declared, upload, newPreviewFront, false},
		{"a chunked upload", "Transfer-Encoding: chunked", fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", len(upload), upload), newPreviewFront, false},
		{"an Expect upload on the owner", declared, upload, newPreviewFront, true},
		{"an Expect upload through a forward hop", declared, upload, newForwardingFront, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token, ts := tt.front(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				_, _ = fmt.Fprintf(w, "%s %d", r.Method, len(body))
			}))
			conn := dialPreview(t, ts, 10*time.Second)
			br := bufio.NewReader(conn)
			head := fmt.Sprintf("POST /p/%s/up HTTP/1.1\r\nHost: preview\r\n%s\r\n", token, tt.framing)
			if tt.expect {
				head += "Expect: 100-continue\r\n"
			}
			if _, err := io.WriteString(conn, head+"\r\n"); err != nil {
				t.Fatalf("write the request head: %v", err)
			}
			if tt.expect {
				if r := readPreviewReply(t, br); r.status != http.StatusContinue {
					t.Fatalf("first reply %d, want 100 before the body is sent", r.status)
				}
			}
			if _, err := io.WriteString(conn, tt.body); err != nil {
				t.Fatalf("write the upload: %v", err)
			}
			r := readPreviewReply(t, br)
			for r.status == http.StatusContinue {
				r = readPreviewReply(t, br)
			}
			if r.status != http.StatusOK || r.body != fmt.Sprintf("POST %d", len(upload)) || r.err != nil || r.close {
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

func TestPreviewRelaysTheUpgradeOfARequestThatCarriesABody(t *testing.T) {
	for _, tt := range []struct {
		name  string
		front previewFront
	}{
		{"on the owner", newPreviewFront},
		{"through a forward hop", newForwardingFront},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token, ts := tt.front(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				conn, _, err := http.NewResponseController(w).Hijack()
				if err != nil {
					return
				}
				defer conn.Close()
				if _, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, conn)
			}))
			conn := dialPreview(t, ts, 5*time.Second)
			if _, err := fmt.Fprintf(conn, "POST /p/%s/ws HTTP/1.1\r\nHost: preview\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nContent-Length: 4\r\n\r\nbo", token); err != nil {
				t.Fatalf("write the upgrade: %v", err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatalf("read the upgrade reply: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusSwitchingProtocols {
				t.Errorf("upgrade status %d with part of the body still to send, want 101", resp.StatusCode)
			}
		})
	}
}

func TestPreviewClosesTheConnectionOfAClientThatStoppedSendingOnceTheReplyIsWhole(t *testing.T) {
	token, ts := newPreviewFront(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = http.NewResponseController(w).EnableFullDuplex()
		w.Header().Set("Content-Length", "2")
		_, _ = io.WriteString(w, "ok")
	}))
	conn := dialPreview(t, ts, 3*time.Second)
	startUpload(t, conn, token, 1<<20, strings.Repeat("u", 1<<10))
	br := bufio.NewReader(conn)
	if r := readPreviewReply(t, br); r.status != http.StatusOK || r.body != "ok" || r.err != nil || !r.close {
		t.Fatalf("reply %d %q, read error %v, Connection: close %t; want the whole 200 and a close", r.status, r.body, r.err, r.close)
	}
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("read after the reply: %v; want io.EOF once the request ends without the rest of the upload", err)
	}
}

func TestUploadBodyCloseReturnsWithNoCallIntoTheRequestBodyLeft(t *testing.T) {
	for _, tt := range []struct {
		name           string
		expect, http10 bool
		run            func(*testing.T, *fakeUploadClient, *uploadBody)
		want           []string
	}{
		{
			name: "a read in flight is aborted before Close returns",
			run: func(t *testing.T, c *fakeUploadClient, b *uploadBody) {
				var wg sync.WaitGroup
				wg.Go(func() { _, _ = b.Read(make([]byte, 8)) })
				<-c.entered
				_ = b.Close()
				c.record("Close returned")
				select {
				case c.reads <- io.EOF:
				default:
				}
				wg.Wait()
				if _, err := b.Read(make([]byte, 8)); !errors.Is(err, http.ErrBodyReadAfterClose) {
					t.Errorf("read after Close: %v, want ErrBodyReadAfterClose", err)
				}
			},
			want: []string{"read", "deadline past", "read returned", "deadline zero", "Close returned"},
		},
		{
			name: "a read in flight after the end of the body finishes before Close returns",
			run: func(_ *testing.T, c *fakeUploadClient, b *uploadBody) {
				c.reads <- io.EOF
				_, _ = b.Read(make([]byte, 8))
				<-c.entered
				var wg sync.WaitGroup
				wg.Go(func() { _, _ = b.Read(make([]byte, 8)) })
				<-c.entered
				wg.Go(func() {
					_ = b.Close()
					c.record("Close returned")
				})
				for !b.done.Load() {
					runtime.Gosched()
				}
				c.reads <- io.EOF
				wg.Wait()
			},
			want: []string{"read", "read returned", "read", "read returned", "Close returned"},
		},
		{
			name: "the Transport's close reading the rest is aborted before Close returns",
			run: func(_ *testing.T, c *fakeUploadClient, b *uploadBody) {
				var wg sync.WaitGroup
				wg.Go(func() { _ = transportBody{b}.Close() })
				<-c.entered
				_ = b.Close()
				c.record("Close returned")
				select {
				case c.reads <- io.EOF:
				default:
				}
				wg.Wait()
			},
			want: []string{"read", "deadline past", "read returned", "deadline zero", "Close returned"},
		},
		{
			name:   "an Expect body never asked for keeps a past deadline and is not closed",
			expect: true,
			run: func(t *testing.T, c *fakeUploadClient, b *uploadBody) {
				close(c.closes)
				c.reads <- http.ErrBodyReadAfterClose
				if _, err := b.Read(make([]byte, 8)); !errors.Is(err, http.ErrBodyReadAfterClose) {
					t.Errorf("read of a closed expect body: %v, want ErrBodyReadAfterClose", err)
				}
				<-c.entered
				c.reads <- io.EOF
				_ = transportBody{b}.Close()
				_ = b.Close()
				c.record("Close returned")
			},
			want: []string{"read", "read returned", "deadline past", "Close returned"},
		},
		{
			name:   "an Expect body on HTTP/1.0 is wanted from the start",
			expect: true,
			http10: true,
			run: func(_ *testing.T, c *fakeUploadClient, b *uploadBody) {
				_ = b.Close()
				c.record("Close returned")
			},
			want: []string{"Close returned"},
		},
		{
			name: "the Transport's close after Close reads nothing",
			run: func(_ *testing.T, c *fakeUploadClient, b *uploadBody) {
				c.reads <- io.EOF
				_ = b.Close()
				c.record("Close returned")
				_ = transportBody{b}.Close()
				c.record("Transport's close returned")
			},
			want: []string{"Close returned", "Transport's close returned"},
		},
		{
			name:   "an Expect body whose read returned data is wanted",
			expect: true,
			run: func(t *testing.T, c *fakeUploadClient, b *uploadBody) {
				c.ready = 16
				c.reads <- io.EOF
				if got, err := io.ReadAll(b); len(got) != 16 || err != nil {
					t.Errorf("read %d bytes, err %v; want 16 and the end", len(got), err)
				}
				_ = b.Close()
				c.record("Close returned")
			},
			want: []string{"read", "read returned", "Close returned"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := &fakeUploadClient{entered: make(chan struct{}, 1), reads: make(chan error, 1), closes: make(chan struct{})}
			req := httptest.NewRequest(http.MethodPost, "/up", nil)
			req.Body, req.ContentLength = c, 16
			if tt.expect {
				req.Header.Set("Expect", "100-continue")
			}
			if tt.http10 {
				req.Proto, req.ProtoMajor, req.ProtoMinor = "HTTP/1.0", 1, 0
			}
			_, b := trackUpload(c, req)
			tt.run(t, c, b)
			if got := c.log(); !slices.Equal(got, tt.want) {
				t.Errorf("events %q, want %q", got, tt.want)
			}
		})
	}
}

func TestUploadBodyTransportCloseReadsOnlyWhatGoServerWouldDrainAndNeverClosesTheBody(t *testing.T) {
	for _, tt := range []struct {
		name                  string
		length, ready, served int64
		closes, expect, ends  bool
		want                  []string
		wantClose             string
	}{
		{
			name:   "at most the drain limit left is read to its end",
			length: 16,
			want:   []string{"read", "read returned", "Transport's close returned", "Close returned"},
		},
		{
			name:      "more than the drain limit left is not read",
			length:    unreadBodyDrain + 1,
			want:      []string{"Transport's close returned", "Close returned"},
			wantClose: "close",
		},
		{
			name:      "an Expect body never asked for is not read",
			length:    16,
			expect:    true,
			want:      []string{"Transport's close returned", "deadline past", "Close returned"},
			wantClose: "close",
		},
		{
			name:      "a declared body on a request that closes its connection is not read",
			length:    16,
			closes:    true,
			want:      []string{"Transport's close returned", "Close returned"},
			wantClose: "close",
		},
		{
			name:   "a chunked body on a request that closes its connection is read",
			length: -1,
			closes: true,
			want:   []string{"read", "read returned", "Transport's close returned", "Close returned"},
		},
		{
			name:      "a chunked body that does not end within the window is left unwanted",
			length:    -1,
			ready:     unreadBodyDrain + 1,
			served:    unreadBodyDrain + 1,
			want:      []string{"Transport's close returned", "deadline past", "Close returned"},
			wantClose: "close",
		},
		{
			name:   "a chunked body that ends exactly at the drain limit is read to its end",
			length: -1,
			ready:  unreadBodyDrain,
			served: unreadBodyDrain,
			want:   []string{"read", "read returned", "Transport's close returned", "Close returned"},
		},
		{
			name:   "a chunked body whose last byte fills the window together with its end is read to its end",
			length: -1,
			ready:  unreadBodyDrain + 1,
			served: unreadBodyDrain + 1,
			ends:   true,
			want:   []string{"Transport's close returned", "Close returned"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := &fakeUploadClient{entered: make(chan struct{}, 1), reads: make(chan error, 1), closes: make(chan struct{}), ready: tt.ready, ends: tt.ends}
			close(c.closes)
			c.reads <- io.EOF
			req := httptest.NewRequest(http.MethodPost, "/up", nil)
			req.Body, req.ContentLength, req.Close = c, tt.length, tt.closes
			if tt.expect {
				req.Header.Set("Expect", "100-continue")
			}
			_, b := trackUpload(c, req)
			out := &http.Request{Body: http.NoBody}
			b.relay(out)
			_ = out.Body.Close()
			c.record("Transport's close returned")
			if b.done.Load() {
				t.Errorf("the Transport's close ended the handler's body")
			}
			h := http.Header{}
			b.closeIfUploading(h)
			_ = b.Close()
			c.record("Close returned")
			if got := c.log(); !slices.Equal(got, tt.want) {
				t.Errorf("events %q, want %q", got, tt.want)
			}
			if got := c.servedBytes(); got != tt.served {
				t.Errorf("the Transport's close read %d bytes, want %d", got, tt.served)
			}
			if got := h.Get("Connection"); got != tt.wantClose {
				t.Errorf("Connection after the Transport's close %q, want %q", got, tt.wantClose)
			}
		})
	}
}

func TestPreviewClosesTheConnectionAfterA502WhenAChunkedUploadDidNotEndWithinTheDrainWindow(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gone := ln.Addr().String()
	_ = ln.Close()
	for _, tt := range []struct {
		name  string
		front func(*testing.T) (string, *httptest.Server)
	}{
		{"on the owner", func(t *testing.T) (string, *httptest.Server) {
			return newPreviewFrontDial(t, func(string, uint16) (net.Conn, error) { return net.Dial("tcp", gone) })
		}},
		{"through a forward hop", func(t *testing.T) (string, *httptest.Server) {
			ts := httptest.NewServer(NewPreviewServer("secret", "node:9000", "entry:7777", &fakePreviewMgr{}).Handler())
			t.Cleanup(ts.Close)
			return mintToken(NewPreviewServer("secret", "node:9000", gone, &fakePreviewMgr{}), "sb_1", 8080, time.Hour), ts
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token, ts := tt.front(t)
			conn := dialPreview(t, ts, 10*time.Second)
			var wg sync.WaitGroup
			wg.Go(func() {
				if _, err := fmt.Fprintf(conn, "POST /p/%s/up HTTP/1.1\r\nHost: preview\r\nTransfer-Encoding: chunked\r\n\r\n", token); err != nil {
					return
				}
				for part := range slices.Chunk([]byte(strings.Repeat("u", 300<<10)), 4<<10) {
					if _, err := fmt.Fprintf(conn, "%x\r\n%s\r\n", len(part), part); err != nil {
						return
					}
				}
				_, _ = io.WriteString(conn, "0\r\n\r\n")
			})
			r := readPreviewReply(t, bufio.NewReader(conn))
			_ = conn.Close()
			wg.Wait()
			if r.status != http.StatusBadGateway || !r.close {
				t.Errorf("reply %d, Connection: close %t; want 502 with a close while the chunked upload has not ended", r.status, r.close)
			}
		})
	}
}

func TestPreviewClosesTheConnectionWhenItAnswers502ForAnUpgradeTheClientDidNotAskFor(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	t.Cleanup(func() {
		select {
		case conn := <-accepted:
			_ = conn.Close()
		default:
		}
	})
	wg.Go(func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		accepted <- conn
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		if _, err := http.ReadRequest(br); err != nil {
			return
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: foo\r\n\r\n"); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, br)
	})
	token, ts := newPreviewFrontDial(t, func(string, uint16) (net.Conn, error) { return net.Dial("tcp", ln.Addr().String()) })

	conn := dialPreview(t, ts, 5*time.Second)
	part := strings.Repeat("u", 1<<10)
	upload := 128 << 10
	startUpload(t, conn, token, upload, part)
	replied := make(chan struct{})
	wg.Go(func() {
		for i := range upload/len(part) - 1 {
			if i == upload/len(part)-2 {
				select {
				case <-replied:
				case <-t.Context().Done():
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
			if _, err := io.WriteString(conn, part); err != nil {
				return
			}
		}
	})
	br := bufio.NewReader(conn)
	r := readPreviewReply(t, br)
	close(replied)
	if r.status != http.StatusBadGateway || !r.close {
		t.Fatalf("reply %d, Connection: close %t; want 502 with a close while the upload is still being sent", r.status, r.close)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("read after the 502: %v; want io.EOF once the upload has been sent", err)
	}
}

type previewDial func(id string, port uint16) (net.Conn, error)

type fakePreviewMgr struct {
	dial previewDial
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
	return newPreviewFrontDial(t, dialGuest(t, guest))
}

func newForwardingFront(t *testing.T, guest http.Handler) (string, *httptest.Server) {
	t.Helper()
	return newForwardingFrontDial(t, dialGuest(t, guest))
}

func newPreviewFrontDial(t *testing.T, dial previewDial) (string, *httptest.Server) {
	t.Helper()
	ps := NewPreviewServer("secret", "node:9000", "node:7777", &fakePreviewMgr{dial: dial})
	ts := httptest.NewServer(ps.Handler())
	t.Cleanup(ts.Close)
	return mintToken(ps, "sb_1", 8080, time.Hour), ts
}

func newForwardingFrontDial(t *testing.T, dial previewDial) (string, *httptest.Server) {
	t.Helper()
	owner := httptest.NewUnstartedServer(nil)
	ownerPS := NewPreviewServer("secret", "node:9000", owner.Listener.Addr().String(), &fakePreviewMgr{dial: dial})
	owner.Config.Handler = ownerPS.Handler()
	owner.Start()
	t.Cleanup(owner.Close)
	ts := httptest.NewServer(NewPreviewServer("secret", "node:9000", "entry:7777", &fakePreviewMgr{}).Handler())
	t.Cleanup(ts.Close)
	return mintToken(ownerPS, "sb_1", 8080, time.Hour), ts
}

func dialGuest(t *testing.T, guest http.Handler) previewDial {
	t.Helper()
	gs := httptest.NewServer(guest)
	t.Cleanup(gs.Close)
	return func(string, uint16) (net.Conn, error) { return net.Dial("tcp", gs.Listener.Addr().String()) }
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

type fakeUploadClient struct {
	http.ResponseWriter
	entered       chan struct{}
	reads         chan error
	closes        chan struct{}
	mu            sync.Mutex
	events        []string
	ready, served int64
	ends          bool
}

func (c *fakeUploadClient) Read(p []byte) (int, error) {
	c.mu.Lock()
	if c.ready > 0 {
		n := min(int64(len(p)), c.ready)
		c.ready -= n
		c.served += n
		end := c.ready == 0 && c.ends
		c.mu.Unlock()
		if end {
			return int(n), io.EOF
		}
		return int(n), nil
	}
	c.mu.Unlock()
	c.record("read")
	select {
	case c.entered <- struct{}{}:
	default:
	}
	err := <-c.reads
	c.record("read returned")
	return 0, err
}

func (c *fakeUploadClient) Close() error {
	c.record("close")
	select {
	case c.entered <- struct{}{}:
	default:
	}
	<-c.closes
	c.record("close returned")
	return nil
}

func (c *fakeUploadClient) SetReadDeadline(d time.Time) error {
	switch {
	case d.IsZero():
		c.record("deadline zero")
	case d.Before(time.Now()):
		c.record("deadline past")
		select {
		case c.reads <- os.ErrDeadlineExceeded:
		default:
		}
	default:
		c.record("deadline future")
	}
	return nil
}

func (c *fakeUploadClient) record(event string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, event)
}

func (c *fakeUploadClient) servedBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.served
}

func (c *fakeUploadClient) log() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

type guestGoneConn struct {
	net.Conn
	gone   <-chan struct{}
	failed chan struct{}
	once   sync.Once
}

func (c *guestGoneConn) Write(p []byte) (int, error) {
	select {
	case <-c.gone:
		c.once.Do(func() { close(c.failed) })
		return 0, net.ErrClosed
	default:
		return c.Conn.Write(p)
	}
}
