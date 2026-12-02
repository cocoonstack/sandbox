package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/projecteru2/core/log"

	"github.com/cocoonstack/sandbox/sandboxd/pool"
)

const (
	// forwardedHeader stops a forward loop when a token's owner no longer names this node.
	forwardedHeader = "X-Sandbox-Preview-Forwarded"

	unreadBodyDrain = 256 << 10
)

type previewClaims struct {
	ID    string `json:"id"`
	Port  uint16 `json:"port"`
	Owner string `json:"owner"`
	Exp   int64  `json:"exp"`
}

// PreviewManager is the slice of the pool manager the preview path needs.
type PreviewManager interface {
	PreviewDial(ctx context.Context, id string, port uint16) (net.Conn, error)
	Sandbox(id string) (pool.SandboxSummary, bool)
}

// PreviewServer serves signed guest HTTP URLs and forwards requests to their owner node.
type PreviewServer struct {
	secret    []byte
	base      string
	owner     string
	mgr       PreviewManager
	transport *http.Transport
}

// NewPreviewServer serves preview URLs signed with secret and minted under base.
func NewPreviewServer(secret, base, owner string, mgr PreviewManager) *PreviewServer {
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	p := &PreviewServer{secret: []byte(secret), base: strings.TrimRight(base, "/"), owner: owner, mgr: mgr}
	p.transport = &http.Transport{
		// A pooled guest conn skips PreviewDial, and with it wakeResolved and the Transition lock
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			id, portStr, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			port, err := strconv.ParseUint(portStr, 10, 16)
			if err != nil {
				return nil, err
			}
			return p.mgr.PreviewDial(ctx, id, uint16(port))
		},
	}
	return p
}

// Mint returns a preview URL for a guest port, valid for ttl.
func (p *PreviewServer) Mint(id string, port uint16, ttl time.Duration) string {
	claims := previewClaims{ID: id, Port: port, Owner: p.owner, Exp: time.Now().Add(ttl).Unix()}
	payload, _ := json.Marshal(claims)
	enc := base64.RawURLEncoding.EncodeToString(payload)
	token := enc + "." + p.sign(enc)
	return fmt.Sprintf("%s/p/%s/", p.base, token)
}

// Handler serves preview requests and health checks on preview_listen.
func (p *PreviewServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/p/{token}/", p.serve)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

func (p *PreviewServer) serve(w http.ResponseWriter, r *http.Request) {
	claims, ok := p.verify(r.PathValue("token"))
	if !ok {
		http.Error(w, "invalid or expired preview token", http.StatusForbidden)
		return
	}
	// The token names the owner by its advertise address at mint time; holding the claim is what counts
	if claims.Owner != p.owner {
		if _, held := p.mgr.Sandbox(claims.ID); !held {
			if r.Header.Get(forwardedHeader) != "" {
				http.Error(w, "preview owner is not this node", http.StatusBadGateway)
				return
			}
			p.forward(w, r, claims.Owner)
			return
		}
	}
	p.proxyLocal(w, r, claims)
}

func (p *PreviewServer) proxyLocal(w http.ResponseWriter, r *http.Request, claims previewClaims) {
	r, up := trackUpload(w, r)
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			up.relay(pr.Out)
			pr.Out.URL.Scheme = "http"
			// The synthetic host carries PreviewDial's target
			pr.Out.URL.Host = fmt.Sprintf("%s:%d", claims.ID, claims.Port)
			pr.Out.URL.Path = "/" + strings.TrimPrefix(pr.In.URL.Path, "/p/"+r.PathValue("token")+"/")
			// The raw form drops the same two segments however the client spelled them, so %2F survives
			pr.Out.URL.RawPath = "/" + strings.SplitN(pr.In.URL.EscapedPath(), "/", 4)[3]
			pr.Out.Header.Del(forwardedHeader)
			// Browser credentials for the preview domain must not reach guest code
			pr.Out.Header.Del("Cookie")
			pr.Out.Header.Del("Authorization")
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Del("Service-Worker-Allowed")
			if resp.StatusCode != http.StatusSwitchingProtocols {
				up.closeIfUploading(resp.Header)
			}
			return nil
		},
		Transport: p.transport,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			up.closeIfUploading(w.Header())
			if code, msg, ok := mapPoolErr(w, err); ok {
				http.Error(w, msg, code)
				return
			}
			log.WithFunc("server.proxyLocal").Errorf(r.Context(), err, "proxy %s:%d", claims.ID, claims.Port)
			http.Error(w, "preview target unreachable", http.StatusBadGateway)
		},
	}
	rp.ServeHTTP(w, r)
}

func (p *PreviewServer) forward(w http.ResponseWriter, r *http.Request, owner string) {
	target := &url.URL{Scheme: "http", Host: owner}
	r, up := trackUpload(w, r)
	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			up.relay(pr.Out)
			pr.SetURL(target)
			pr.Out.Host = pr.In.Host
			pr.Out.Header.Set(forwardedHeader, p.owner)
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode != http.StatusSwitchingProtocols {
				up.closeIfUploading(resp.Header)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			log.WithFunc("server.forward").Errorf(r.Context(), err, "forward to owner %s", owner)
			http.Error(w, "owner node unreachable", http.StatusBadGateway)
		},
	}
	rp.ServeHTTP(w, r)
}

func (p *PreviewServer) sign(enc string) string {
	mac := hmac.New(sha256.New, p.secret)
	_, _ = mac.Write([]byte(enc))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (p *PreviewServer) verify(token string) (previewClaims, bool) {
	enc, sig, found := strings.Cut(token, ".")
	if !found || !hmac.Equal([]byte(sig), []byte(p.sign(enc))) {
		return previewClaims{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return previewClaims{}, false
	}
	var claims previewClaims
	if err := json.Unmarshal(payload, &claims); err != nil || time.Now().Unix() > claims.Exp {
		return previewClaims{}, false
	}
	return claims, true
}

func (s *Server) handlePreview(w http.ResponseWriter, r *http.Request) {
	if s.preview == nil {
		writeErr(w, http.StatusNotImplemented, "preview not configured")
		return
	}
	req, ok := decodeBodyStrict[PreviewRequest](w, r)
	if !ok {
		return
	}
	if req.Port == 0 {
		writeErr(w, http.StatusBadRequest, "port must be 1-65535")
		return
	}
	id := r.PathValue("id")
	deadline, err := s.mgr.ClaimDeadline(id, req.Token)
	if err != nil {
		writeResult(w, r, "preview", id, "preview failed", err, func() {})
		return
	}
	ttl := req.TTL()
	switch {
	case !deadline.IsZero():
		if lease := time.Until(deadline); ttl <= 0 || ttl > lease {
			ttl = lease
		}
	case ttl <= 0:
		ttl = previewTTL
	}
	writeJSON(w, http.StatusOK, PreviewResponse{URL: s.preview.Mint(id, req.Port, ttl)})
}

type uploadBody struct {
	src       io.ReadCloser
	rc        *http.ResponseController
	noDrain   bool
	eof, done atomic.Bool
	mu        sync.Mutex
	left      int64
	unwanted  bool
}

func trackUpload(w http.ResponseWriter, r *http.Request) (*http.Request, *uploadBody) {
	b := &uploadBody{
		src:      r.Body,
		rc:       http.NewResponseController(w),
		noDrain:  r.Close && r.ContentLength > 0,
		left:     r.ContentLength,
		unwanted: r.ProtoAtLeast(1, 1) && r.Header.Get("Expect") != "",
	}
	if r.ContentLength == 0 {
		b.eof.Store(true)
		return r, b
	}
	out := r.WithContext(r.Context())
	out.Body = b
	return out, b
}

func (b *uploadBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done.Load() {
		return 0, http.ErrBodyReadAfterClose
	}
	return b.read(p)
}

func (b *uploadBody) Close() error {
	b.done.Store(true)
	if !b.mu.TryLock() {
		aborted := !b.eof.Load()
		if aborted {
			_ = b.rc.SetReadDeadline(time.Unix(1, 0))
		}
		b.mu.Lock()
		if aborted {
			_ = b.rc.SetReadDeadline(time.Time{})
		}
	}
	if b.unwanted {
		_ = b.rc.SetReadDeadline(time.Unix(1, 0))
	}
	b.mu.Unlock()
	return nil
}

func (b *uploadBody) relay(out *http.Request) {
	if out.Body != nil {
		out.Body = transportBody{b}
	}
}

func (b *uploadBody) closeIfUploading(h http.Header) {
	if !b.eof.Load() {
		h.Set("Connection", "close")
	}
}

func (b *uploadBody) read(p []byte) (int, error) {
	n, err := b.src.Read(p)
	b.left -= int64(n)
	if !errors.Is(err, http.ErrBodyReadAfterClose) {
		b.unwanted = false
	}
	if errors.Is(err, io.EOF) {
		b.eof.Store(true)
	}
	return n, err
}

type transportBody struct{ *uploadBody }

func (b transportBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.done.Load() || b.unwanted || b.noDrain || b.left > unreadBodyDrain {
		return nil
	}
	if _, err := io.CopyN(io.Discard, unlocked(b), unreadBodyDrain+1); err == nil && !b.eof.Load() {
		b.unwanted = true
	}
	return nil
}

type unlocked struct{ *uploadBody }

func (b unlocked) Read(p []byte) (int, error) {
	return b.read(p)
}
