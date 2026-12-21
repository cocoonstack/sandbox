package egress

import (
	"bufio"
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestInterceptLeafCaches(t *testing.T) {
	ca := testCA(t)
	p := New(Policy{}, nil, ca, fixedDial("127.0.0.1:1"), nil, nil)
	a, err := p.leafFor("example.com")
	if err != nil {
		t.Fatalf("leaf a: %v", err)
	}
	b, err := p.leafFor("example.com")
	if err != nil {
		t.Fatalf("leaf b: %v", err)
	}
	if a != b {
		t.Error("per-sandbox leaf cache missed for the same host")
	}
}

func TestInterceptLeafClampedToTheIntermediateStaysCached(t *testing.T) {
	ca := testCA(t)
	ca.interCert.NotAfter = time.Now().Add(time.Hour).Truncate(time.Second)
	p := New(Policy{}, nil, ca, fixedDial("127.0.0.1:1"), nil, nil)
	a, err := p.leafFor("example.com")
	if err != nil {
		t.Fatalf("leafFor: %v", err)
	}
	b, err := p.leafFor("example.com")
	if err != nil {
		t.Fatalf("leafFor again: %v", err)
	}
	if a != b {
		t.Error("leaf re-signed although its end is the intermediate's own")
	}
}

func TestInterceptLeafCacheBounded(t *testing.T) {
	ca := testCA(t)
	p := New(Policy{}, nil, ca, fixedDial("127.0.0.1:1"), nil, nil)
	for i := range maxLeaves + 50 {
		if _, err := p.leafFor(fmt.Sprintf("h%d.example.com", i)); err != nil {
			t.Fatalf("leaf %d: %v", i, err)
		}
	}
	if n := len(p.leaves); n > maxLeaves {
		t.Errorf("leaf cache grew to %d, want <= %d", n, maxLeaves)
	}
}

func TestInterceptInjectsSecretIntoHTTPS(t *testing.T) {
	events := make(chan Event, 4)
	p, guestRoots, upstream := interceptProxy(t, Rule{Host: "example.com", Methods: []string{"GET"}, Secret: "gh", Intercept: InterceptAlways}, events)
	front := serveTrusting(t, p, upstream)

	tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	resp := roundTripTLS(t, tc, http.MethodGet)
	defer func() { _ = resp.Body.Close() }()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || string(body) != "hello" {
		t.Fatalf("got %d %q, want 200 hello", resp.StatusCode, body)
	}
	if seen := resp.Header.Get("X-Auth-Seen"); seen != "Bearer SECRET" {
		t.Errorf("upstream saw Authorization %q, want the injected secret", seen)
	}
	if seen := resp.Header.Get("X-Host-Seen"); seen != "example.com" {
		t.Errorf("upstream saw Host %q, want the guest's own header preserved", seen)
	}
	if ev := recvEvent(t, events); ev.Method != http.MethodConnect || ev.Host != "example.com" || ev.Decision != DecisionAllow {
		t.Errorf("tunnel audit event = %+v, want CONNECT/example.com/allow", ev)
	}
	if ev := recvEvent(t, events); ev.Method != http.MethodGet || ev.Injected != "gh" || ev.Decision != DecisionAllow {
		t.Errorf("audit event = %+v, want GET/gh/allow", ev)
	}
}

func TestInterceptKeepsAClientHelloSentBeforeThe200(t *testing.T) {
	p, guestRoots, upstream := interceptProxy(t, Rule{Host: "example.com", Methods: []string{"GET"}, Intercept: InterceptAlways}, nil)
	front := serveTrusting(t, p, upstream)

	raw, err := net.Dial("tcp", front.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer func() { _ = raw.Close() }()
	_ = raw.SetDeadline(time.Now().Add(5 * time.Second))
	tc := tls.Client(&earlyConn{Conn: raw, preamble: "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"}, &tls.Config{ServerName: "example.com", RootCAs: guestRoots})
	if err := tc.Handshake(); err != nil {
		t.Fatalf("handshake with the ClientHello sent alongside CONNECT: %v", err)
	}
	resp := roundTripTLS(t, tc, http.MethodGet)
	defer func() { _ = resp.Body.Close() }()
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK || string(body) != "hello" {
		t.Errorf("got %d %q, want 200 hello", resp.StatusCode, body)
	}
}

func TestInterceptBindsInnerRequestToInterceptRule(t *testing.T) {
	policy := Policy{Allow: []Rule{
		{Host: "*.example.com"},
		{Host: "api.example.com", Secret: "gh", Intercept: InterceptAlways},
	}}
	p, guestRoots, upstream := interceptProxyPolicy(t, policy, nil)
	front := serveTrusting(t, p, upstream)

	tc := connectTLS(t, front.Listener.Addr().String(), "api.example.com:443", "api.example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	resp := roundTripTLSHost(t, tc, http.MethodGet, "api.example.com")
	defer func() { _ = resp.Body.Close() }()

	if seen := resp.Header.Get("X-Auth-Seen"); seen != "Bearer SECRET" {
		t.Errorf("upstream saw Authorization %q, want the intercept rule's secret (shadowing plain rule stole the decision)", seen)
	}
}

func TestInterceptEnforcesRuleMethods(t *testing.T) {
	for _, tt := range []struct {
		name   string
		policy Policy
		host   string
		method string
		want   int
	}{
		{"a capture rule keeps its method filter", Policy{Allow: []Rule{
			{Host: "*.example.com"},
			{Host: "api.example.com", Methods: []string{"GET"}, Intercept: InterceptAlways},
		}}, "api.example.com", http.MethodPost, http.StatusForbidden},
		{"a later intercept rule is reached by its method", Policy{Allow: []Rule{
			{Host: "*.example.com", Methods: []string{"GET"}, Intercept: InterceptAlways},
			{Host: "api.example.com", Methods: []string{"POST"}, Intercept: InterceptAlways},
		}}, "api.example.com", http.MethodPost, http.StatusOK},
		{"a method outside the rule is filtered", Policy{Allow: []Rule{
			{Host: "example.com", Methods: []string{"GET"}, Intercept: InterceptAlways},
		}}, "example.com", http.MethodPost, http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p, guestRoots, upstream := interceptProxyPolicy(t, tt.policy, nil)
			front := serveTrusting(t, p, upstream)

			tc := connectTLS(t, front.Listener.Addr().String(), tt.host+":443", tt.host, guestRoots)
			defer func() { _ = tc.Close() }()
			resp := roundTripTLSHost(t, tc, tt.method, tt.host)
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != tt.want {
				t.Errorf("%s over the intercepted tunnel got %d, want %d", tt.method, resp.StatusCode, tt.want)
			}
		})
	}
}

func TestInterceptForcesAuthorityOnForeignHost(t *testing.T) {
	p, guestRoots, upstream := interceptProxy(t, Rule{Host: "example.com", Intercept: InterceptAlways}, nil)
	front := serveTrusting(t, p, upstream)

	tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	resp := roundTripTLSHost(t, tc, http.MethodGet, "evil.example.net")
	defer func() { _ = resp.Body.Close() }()

	if seen := resp.Header.Get("X-Host-Seen"); seen != "example.com:443" {
		t.Errorf("foreign Host forwarded as %q, want the CONNECT authority", seen)
	}
}

func TestCloseRevokesInterceptedSession(t *testing.T) {
	p, guestRoots, upstream := interceptProxy(t, Rule{Host: "example.com", Intercept: InterceptAlways}, nil)
	front := serveTrusting(t, p, upstream)

	tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	resp := roundTripTLS(t, tc, http.MethodGet)
	_ = resp.Body.Close()

	p.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.com/x", nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if err := req.Write(tc); err == nil {
		revived, err := http.ReadResponse(bufio.NewReader(tc), req)
		if err == nil {
			_ = revived.Body.Close()
			t.Error("established intercepted session survived proxy Close")
		}
	}
}

func TestInterceptRejectsUntrustedUpstream(t *testing.T) {
	p, guestRoots, _ := interceptProxy(t, Rule{Host: "example.com", Intercept: InterceptAlways}, nil)
	front := serveFront(t, p)

	tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	resp := roundTripTLS(t, tc, http.MethodGet)
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("untrusted upstream got %d, want 502 (proxy verifies against real roots)", resp.StatusCode)
	}
}

func TestInterceptGivesUpOnAnUpstreamThatNeverAnswersTheTLSHandshake(t *testing.T) {
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = silent.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		if conn, acceptErr := silent.Accept(); acceptErr == nil {
			accepted <- conn
		}
	}()
	ca := testCA(t)
	p := New(Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, nil, ca, fixedDial(silent.Addr().String()), nil, nil)
	pools := p.pools.Load()
	for name, tr := range map[string]*http.Transport{"direct": pools.tr, "intercept": pools.mitm, "routed": p.transport("socks5://127.0.0.1:1", true)} {
		if tr.TLSHandshakeTimeout != interceptTimeout {
			t.Errorf("%s transport TLS handshake timeout = %v, want %v", name, tr.TLSHandshakeTimeout, interceptTimeout)
		}
	}
	pools.mitm.TLSHandshakeTimeout = 200 * time.Millisecond
	front := serveFront(t, p)

	tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", rootsFor(t, ca))
	defer func() { _ = tc.Close() }()
	resp := roundTripTLS(t, tc, http.MethodGet)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("silent upstream got %d, want 502", resp.StatusCode)
	}
	conn := <-accepted
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err = io.Copy(io.Discard, conn); err != nil {
		t.Errorf("the proxy kept its upstream connection after the handshake timeout: %v", err)
	}
}

func TestInterceptInjectsClaimCredentialsBelowThePoolSecret(t *testing.T) {
	events := make(chan Event, 4)
	secrets := credSecrets{fakeSecrets: fakeSecrets{"gh": {"Authorization", "Bearer SECRET"}}, creds: map[string][]Credential{"example.com": {
		{Name: "API", Header: "X-Api-Key", Value: "k1"},
		{Name: "AUTH", Header: "authorization", Value: "claim"},
		{Name: "EMPTY", Header: "X-Empty", Value: ""},
		{Name: "LATER", Header: "X-Api-Key", Value: "k2"},
	}}}
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "example.com", Secret: "gh", Intercept: InterceptAlways}}}, secrets, events)
	front := serveTrusting(t, p, upstream)

	tc := connectTLS(t, front.Listener.Addr().String(), "Example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	req := newRequest(t, http.MethodGet, "/echo", "")
	req.Header.Set("X-Api-Key", "placeholder")
	req.Header.Set("X-Empty", "guest")
	r := send(t, tc, req)
	seen, _ := r.seen(t)

	if seen.Key != "k1" {
		t.Errorf("upstream saw X-Api-Key %q, want the first claim credential in order", seen.Key)
	}
	if got := r.header.Get("X-Auth-Seen"); got != "Bearer SECRET" {
		t.Errorf("upstream saw Authorization %q, want the pool secret kept over the claim's", got)
	}
	if seen.Empty != "guest" {
		t.Errorf("upstream saw X-Empty %q, want the guest's value kept for an empty credential", seen.Empty)
	}
	_ = recvEvent(t, events)
	if ev := recvEvent(t, events); ev.Injected != "gh,claim:API" {
		t.Errorf("audit Injected %q, want gh,claim:API", ev.Injected)
	}
}

func TestInterceptInjectsAPlaceholderCredentialOnlyWhereTheGuestSentIt(t *testing.T) {
	secrets := credSecrets{creds: map[string][]Credential{"example.com": {
		{Name: "GIT", Header: "X-Api-Key", Value: "real", Placeholder: "@GIT@"},
	}}}
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, secrets, nil)
	front := serveTrusting(t, p, upstream)

	for sent, want := range map[string]string{"@GIT@": "real", "": "", "@OTHER@": "@OTHER@"} {
		tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
		req := newRequest(t, http.MethodGet, "/echo", "")
		if sent != "" {
			req.Header.Set("X-Api-Key", sent)
		}
		seen, _ := send(t, tc, req).seen(t)
		_ = tc.Close()
		if seen.Key != want {
			t.Errorf("guest sent %q: upstream saw %q, want %q", sent, seen.Key, want)
		}
	}
}

func TestAnInjectRuleInterceptsOnlyForAClaimWithACredentialForTheHost(t *testing.T) {
	secrets := credSecrets{creds: map[string][]Credential{"example.com": {{Name: "KEY", Header: "X-Api-Key", Value: "real"}}}}
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "*", Intercept: InterceptInject}}}, secrets, nil)
	front := serveTrusting(t, p, upstream)

	for _, tt := range []struct {
		target    string
		roots     *x509.CertPool
		sent, key string
	}{
		{"Example.com:443", guestRoots, "", "real"},
		{"other.test:443", trustUpstream(upstream), "guest", "guest"},
	} {
		tc := connectTLS(t, front.Listener.Addr().String(), tt.target, "example.com", tt.roots)
		req := newRequest(t, http.MethodGet, "/echo", "")
		if tt.sent != "" {
			req.Header.Set("X-Api-Key", tt.sent)
		}
		seen, _ := send(t, tc, req).seen(t)
		_ = tc.Close()
		if seen.Key != tt.key {
			t.Errorf("CONNECT %s: upstream saw X-Api-Key %q, want %q", tt.target, seen.Key, tt.key)
		}
	}
}

func TestAnInjectRuleInterceptsOnlyAProxyDoorTunnelWithACredential(t *testing.T) {
	ca := testCA(t)
	creds := credSecrets{creds: map[string][]Credential{
		"empty.test": {{Name: "E", Header: "X-Key", Value: ""}},
		"graph.test": {{Name: "G", Query: "access_token", Value: "g", Placeholder: "@G@"}},
	}}
	for _, tt := range []struct {
		name      string
		secrets   Secrets
		host      string
		injects   bool
		intercept bool
	}{
		{"a claim with no secrets", nil, "graph.test", true, false},
		{"an empty credential", creds, "empty.test", true, false},
		{"a host without a credential", creds, "plain.test", true, false},
		{"a credential on the proxy door", creds, "graph.test", true, true},
		{"a credential on the SOCKS door", creds, "graph.test", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := New(Policy{Allow: []Rule{{Host: "*", Intercept: InterceptInject}}}, tt.secrets, ca, fixedDial(""), nil, nil)
			if d, intercept := p.tunnelDecision(tt.host, 443, tt.injects); d != DecisionAllow || intercept != tt.intercept {
				t.Errorf("decision %v intercept %t, want an allow with intercept %t", d, intercept, tt.intercept)
			}
		})
	}
}

func TestAnAlwaysRuleOutranksAnEarlierInjectRule(t *testing.T) {
	ca := testCA(t)
	policy := Policy{Allow: []Rule{{Host: "*", Intercept: InterceptInject}, {Host: "api.github.com", Methods: []string{"GET"}, Secret: "gh", Intercept: InterceptAlways}}}
	if _, intercept := New(policy, fakeSecrets{}, ca, fixedDial(""), nil, nil).tunnelDecision("api.github.com", 443, true); !intercept {
		t.Error("a claim without a credential spliced a host an always rule intercepts")
	}
	for _, tt := range []struct {
		host, method string
		decision     Decision
		mode         InterceptMode
	}{
		{"api.github.com", http.MethodGet, DecisionAllow, InterceptAlways},
		{"api.github.com", http.MethodPost, DecisionDeny, InterceptOff},
		{"graph.test", http.MethodPost, DecisionAllow, InterceptInject},
	} {
		if rule, d := policy.EvalInner(tt.host, tt.method, 443); d != tt.decision || rule.Intercept != tt.mode {
			t.Errorf("EvalInner %s %s = %+v/%v, want %v with mode %d", tt.method, tt.host, rule, d, tt.decision, tt.mode)
		}
	}
}

func TestInterceptSubstitutesAQueryCredentialAndScrubsItsEcho(t *testing.T) {
	secrets := credSecrets{creds: map[string][]Credential{"example.com": {{Name: "SERP", Query: "api_key", Value: "real key/+", Placeholder: "@SERP@"}}}}
	events := make(chan Event, 8)
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, secrets, events)
	front := serveTrusting(t, p, upstream)

	for _, tt := range []struct {
		query, want, injected string
	}{
		{"b=2&api_key=%40SERP%40&a=1", "b=2&api_key=real+key%2F%2B&a=1", "claim:SERP"},
		{"api_key=@SERP@&api_key=%40SERP%40", "api_key=real+key%2F%2B&api_key=%40SERP%40", "claim:SERP"},
		{"api_key=other&x=%40SERP%40", "api_key=other&x=%40SERP%40", ""},
		{"", "", ""},
	} {
		tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
		req := newRequest(t, http.MethodGet, "/echo?"+tt.query, "")
		if tt.injected != "" {
			req.Header.Set("Accept-Encoding", "gzip")
		}
		r := send(t, tc, req)
		_ = tc.Close()
		seen, reflected := r.seen(t)
		if seen.Query != tt.want {
			t.Errorf("query %q reached the upstream as %q, want %q", tt.query, seen.Query, tt.want)
		}
		if loc := r.header.Get("Location"); strings.Contains(loc, "real") || strings.Contains(reflected, "real") {
			t.Errorf("query %q: the guest received Location %q and body %q, one holding the value", tt.query, loc, reflected)
		}
		if enc := r.header.Get("X-Encoding-Seen"); tt.injected != "" && enc != "identity" {
			t.Errorf("query %q: upstream saw Accept-Encoding %q, want identity", tt.query, enc)
		}
		_ = recvEvent(t, events)
		if ev := recvEvent(t, events); ev.Injected != tt.injected {
			t.Errorf("query %q: audit Injected %q, want %q", tt.query, ev.Injected, tt.injected)
		}
	}
}

func TestInterceptRefusesACodedBodyOnAScrubbedRequest(t *testing.T) {
	secrets := credSecrets{creds: map[string][]Credential{"example.com": {{Name: "SERP", Query: "api_key", Value: "real key/+", Placeholder: "@SERP@"}}}}
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, secrets, nil)
	front := serveTrusting(t, p, upstream)

	for _, tt := range []struct {
		coding string
		status int
	}{
		{"gzip", http.StatusBadGateway},
		{"identity", http.StatusOK},
	} {
		t.Run(tt.coding, func(t *testing.T) {
			tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
			defer func() { _ = tc.Close() }()
			r := send(t, tc, newRequest(t, http.MethodGet, "/echo?api_key=%40SERP%40&coded="+tt.coding, ""))
			if r.status != tt.status {
				t.Errorf("status = %d, want %d", r.status, tt.status)
			}
			if strings.Contains(r.body, "real") || strings.Contains(r.body, "\x1f\x8b") {
				t.Errorf("the guest received body %q, want neither the value nor gzip bytes", r.body)
			}
			if tt.status == http.StatusOK {
				return
			}
			for _, h := range []string{"Content-Encoding", "Location"} {
				if v := r.header.Get(h); v != "" {
					t.Errorf("the guest received the origin's %s %q, want nothing forwarded", h, v)
				}
			}
		})
	}
}

func TestInterceptSubstitutesABodyCredentialInASmallFormOrJSONBody(t *testing.T) {
	secrets := credSecrets{creds: map[string][]Credential{"example.com": {
		{Name: "FB", Query: "access_token", Body: true, Value: `real "tok"&`, Placeholder: "@FB@"},
		{Name: "URLONLY", Query: "key", Value: "other", Placeholder: "@URL@"},
	}}}
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, secrets, nil)
	front := serveTrusting(t, p, upstream)

	big := "access_token=%40FB%40&pad=" + strings.Repeat("x", maxInjectBody)
	for _, tt := range []struct {
		name, ctype, body, want string
	}{
		{"form", "application/x-www-form-urlencoded", "a=1&access_token=%40FB%40&key=%40URL%40&access_token=%40FB%40", "a=1&access_token=real+%22tok%22%26&key=%40URL%40&access_token=%40FB%40"},
		{"json", "application/json; charset=utf-8", `{"message":"@FB@", "access_token":"@FB@","n":{"access_token": "@FB@"},"a":["@FB@"]}`, `{"message":"@FB@", "access_token":"real \"tok\"&","n":{"access_token": "@FB@"},"a":["@FB@"]}`},
		{"other type", "text/plain", "access_token=%40FB%40", "access_token=%40FB%40"},
		{"oversized", "application/x-www-form-urlencoded", big, big},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
			req := newRequest(t, http.MethodPost, "/echo", tt.body)
			req.Header.Set("Content-Type", tt.ctype)
			seen, _ := send(t, tc, req).seen(t)
			_ = tc.Close()
			if seen.Body != tt.want || seen.Length != int64(len(tt.want)) {
				t.Errorf("upstream saw body %.80q length %d, want %.80q length %d", seen.Body, seen.Length, tt.want, len(tt.want))
			}
		})
	}
}

func TestACredentialFillsOnlyTheFirstMatchingParameter(t *testing.T) {
	value := strings.Repeat("v", 8<<10)
	form := strings.Repeat("access_token=%40FB%40&", 3600)
	if got := replaceParam(form, "access_token", "@FB@", value); len(got) != len(form)-len("%40FB%40")+len(value) {
		t.Errorf("3600 repeated pairs grew the form to %d bytes, want one fill on %d", len(got), len(form))
	}
	doc := `{"access_token":"@FB@","access_token":"@FB@"}`
	if got := replaceMember(doc, "access_token", "@FB@", "v"); got != `{"access_token":"v","access_token":"@FB@"}` {
		t.Errorf("a repeated member filled as %s, want only the first", got)
	}
}

func TestAValueThatContainsAnotherIsScrubbedWhole(t *testing.T) {
	sc := newScrubber([]Credential{
		{Name: "FB_APP_ID", Query: "app_id", Value: "1234567890", Placeholder: "@ID@"},
		{Name: "FB_SECRET", Query: "secret", Value: "s3cr3tAppSecret", Placeholder: "@SEC@"},
		{Name: "FB_TOKEN", Query: "access_token", Value: "1234567890|s3cr3tAppSecret", Placeholder: "@TOK@"},
	})
	echo := "access_token=1234567890%7Cs3cr3tAppSecret&raw=1234567890|s3cr3tAppSecret"
	h := http.Header{"Location": {"/next?" + echo}}
	sc.header(h)
	body, _ := io.ReadAll(&scrubReader{src: strings.NewReader(echo), sc: sc})
	for _, got := range []string{h.Get("Location"), string(body)} {
		if strings.Contains(got, "s3cr3t") || strings.Contains(got, "@ID@") {
			t.Errorf("scrubbed %q, want the token replaced whole", got)
		}
	}
}

func TestAContainedValueSplitByAReadIsScrubbedWhole(t *testing.T) {
	for _, tt := range []struct {
		name, short, long string
	}{
		{"prefix", "1234567890", "1234567890|s3cr3tvalue"},
		{"middle", "id", "s3cr3t|id|t41l"},
		{"suffix", "s3cr3tvalue", "1234567890|s3cr3tvalue"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sc := newScrubber([]Credential{
				{Name: "SHORT", Query: "a", Value: tt.short, Placeholder: "@A@"},
				{Name: "LONG", Query: "b", Value: tt.long, Placeholder: "@B@"},
			})
			body := "next=" + tt.long + "&x"
			for cut := range len(body) + 1 {
				out, _ := io.ReadAll(&scrubReader{src: chunked(body[:cut], body[cut:]), sc: sc})
				if string(out) != "next=@B@&x" {
					t.Errorf("cut at %d scrubbed to %q, want next=@B@&x", cut, out)
				}
			}
		})
	}
}

func TestAnEncodedParameterNameIsFilled(t *testing.T) {
	if got := replaceParam("a=1&user%5Btoken%5D=%40K%40", "user[token]", "@K@", "v"); got != "a=1&user%5Btoken%5D=v" {
		t.Errorf("an encoded name filled as %q, want its value replaced", got)
	}
	if got := replaceMember(`{"access\u005ftoken":"@FB@"}`, "access_token", "@FB@", "v"); got != `{"access\u005ftoken":"v"}` {
		t.Errorf("an escaped JSON name filled as %s, want its value replaced", got)
	}
}

func TestARangeCannotSplitAScrubbedQueryValue(t *testing.T) {
	secrets := credSecrets{creds: map[string][]Credential{"example.com": {{Name: "K", Query: "api_key", Value: "SECRETVALUE0123456789", Placeholder: "@K@"}}}}
	p, guestRoots, upstream := interceptProxySecrets(t, Policy{Allow: []Rule{{Host: "*", Intercept: InterceptInject}}}, secrets, nil)
	front := serveTrusting(t, p, upstream)

	for _, byteRange := range []string{"bytes=0-9", "bytes=10-20", "bytes=0-3,10-13"} {
		tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
		req := newRequest(t, http.MethodGet, "/range?api_key=%40K%40", "")
		req.Header.Set("Range", byteRange)
		r := send(t, tc, req)
		_ = tc.Close()
		if r.status != http.StatusOK || r.body != "@K@" {
			t.Errorf("Range %s: guest got %d %q, want the whole value scrubbed to its placeholder", byteRange, r.status, r.body)
		}
	}
}

func TestAScrubberCoversTheCommonEscapings(t *testing.T) {
	value := "ab cd/ef<g"
	sc := newScrubber([]Credential{{Name: "K", Query: "k", Value: value, Placeholder: "@K@"}})
	echoes := strings.Join([]string{value, url.QueryEscape(value), url.PathEscape(value), `ab cd\/ef<g`}, "|")
	out, _ := io.ReadAll(&scrubReader{src: strings.NewReader(echoes), sc: sc})
	h := http.Header{"Location": {"/next?k=" + url.QueryEscape(value)}}
	sc.header(h)
	if strings.Contains(string(out), "cd") || strings.Contains(h.Get("Location"), "cd") {
		t.Errorf("scrubbed body %q and Location %q, want every escaping of the value replaced", out, h.Get("Location"))
	}
}

func TestScrubReaderReplacesAcrossChunksAndHoldsOnlyAPossibleMatch(t *testing.T) {
	sc := newScrubber([]Credential{{Name: "S", Query: "s", Value: "SECRET", Placeholder: "@S@"}})
	for _, tt := range []struct {
		name   string
		chunks []string
		first  string
		all    string
	}{
		{"split match", []string{"a SEC", "RET b"}, "a ", "a @S@ b"},
		{"event tail", []string{"data: x\n\n", "data: SECRET\n\n"}, "data: x\n\n", "data: x\n\ndata: @S@\n\n"},
		{"prefix at the end", []string{"x SECR"}, "x ", "x SECR"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &scrubReader{src: chunked(tt.chunks...), sc: sc}
			buf := make([]byte, 64)
			n, _ := s.Read(buf)
			if got := string(buf[:n]); got != tt.first {
				t.Errorf("first read %q, want %q", got, tt.first)
			}
			rest, _ := io.ReadAll(s)
			if got := string(buf[:n]) + string(rest); got != tt.all {
				t.Errorf("scrubbed %q, want %q", got, tt.all)
			}
		})
	}
}

func TestInterceptStreamsAnEventStreamAsItArrives(t *testing.T) {
	release := make(chan struct{})
	upstream := httptest.NewTLSServer(sseHandler(release))
	defer upstream.Close()
	defer close(release)
	ca := testCA(t)
	p := New(Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, nil, ca, fixedDial(upstream.Listener.Addr().String()), nil, nil)
	guestRoots := rootsFor(t, ca)
	front := serveTrusting(t, p, upstream)

	tc := connectTLS(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	_ = tc.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp := roundTripTLS(t, tc, http.MethodGet)
	defer func() { _ = resp.Body.Close() }()
	if line, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil || line != "data: one\n" {
		t.Errorf("first event %q, %v; want it before the origin ends the stream", line, err)
	}
}

func TestAnUpstreamDyingMidBodyTruncatesTheInterceptedResponse(t *testing.T) {
	scrub := credSecrets{creds: map[string][]Credential{"example.com": {{Name: "SERP", Query: "api_key", Value: "real", Placeholder: "@SERP@"}}}}
	for _, tt := range []struct {
		name, length, target string
		secrets              Secrets
	}{
		{"streamed", "", "/x", nil},
		{"scrubbed with a declared length", "100", "/x?api_key=@SERP@", scrub},
	} {
		t.Run(tt.name, func(t *testing.T) {
			upstream := httptest.NewTLSServer(dyingMidBody(tt.length))
			defer upstream.Close()
			ca := testCA(t)
			p := New(Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, tt.secrets, ca, fixedDial(upstream.Listener.Addr().String()), nil, nil)
			guestRoots := rootsFor(t, ca)
			tc := connectTLS(t, serveTrusting(t, p, upstream).Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
			defer func() { _ = tc.Close() }()
			req := newRequest(t, http.MethodGet, tt.target, "")
			if err := req.Write(tc); err != nil {
				t.Fatalf("write request: %v", err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(tc), req)
			if err != nil {
				t.Fatalf("read response: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if _, err = io.ReadAll(resp.Body); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("read body: %v, want io.ErrUnexpectedEOF", err)
			}
		})
	}
}

func TestARelayedReplyStaysWholeWhenTheUpstreamAnswersBeforeTheUploadEnds(t *testing.T) {
	reply := strings.Repeat("r", 256<<10)
	answered := make(chan struct{})
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		_ = rc.EnableFullDuplex()
		w.Header().Set("Content-Length", strconv.Itoa(len(reply)))
		w.WriteHeader(http.StatusOK)
		_ = rc.Flush()
		close(answered)
		_, _ = io.WriteString(w, reply)
	}))
	defer upstream.Close()
	ca := testCA(t)
	p := New(Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, nil, ca, fixedDial(upstream.Listener.Addr().String()), nil, nil)
	tc := connectTLS(t, serveTrusting(t, p, upstream).Listener.Addr().String(), "example.com:443", "example.com", rootsFor(t, ca))
	defer func() { _ = tc.Close() }()
	_ = tc.SetDeadline(time.Now().Add(10 * time.Second))

	upload := strings.Repeat("u", 16<<10)
	if _, err := fmt.Fprintf(tc, "POST /up HTTP/1.1\r\nHost: example.com\r\nContent-Length: %d\r\n\r\n%s", len(upload), upload[:1<<10]); err != nil {
		t.Fatalf("write the request head: %v", err)
	}
	<-answered
	for part := range slices.Chunk([]byte(upload[1<<10:]), 5<<10) {
		time.Sleep(20 * time.Millisecond)
		if _, err := tc.Write(part); err != nil {
			t.Fatalf("write the rest of the upload: %v", err)
		}
	}
	resp, err := http.ReadResponse(bufio.NewReader(tc), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if body, err := io.ReadAll(resp.Body); err != nil || len(body) != len(reply) {
		t.Errorf("guest read %d of %d reply bytes, err %v; want the whole reply", len(body), len(reply), err)
	}
}

func TestAGuestThatStopsItsUploadAtAnEarlyAnswerGetsTheWholeReplyAndAClose(t *testing.T) {
	scrub := credSecrets{creds: map[string][]Credential{"example.com": {{Name: "K", Query: "api_key", Value: "real", Placeholder: "@K@"}}}}
	reply := strings.Repeat("n", 8<<10)
	for _, tt := range []struct {
		name, target string
		declared     bool
		secrets      Secrets
		guestLength  int64
	}{
		{"a chunked reply", "/up", false, nil, -1},
		{"a scrubbed reply", "/up?api_key=%40K%40", true, scrub, -1},
		{"a length-delimited reply", "/up", true, nil, int64(len(reply))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				rc := http.NewResponseController(w)
				_ = rc.EnableFullDuplex()
				if tt.declared {
					w.Header().Set("Content-Length", strconv.Itoa(len(reply)))
				}
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, reply)
				_ = rc.Flush()
			}))
			t.Cleanup(upstream.Close)
			ca := testCA(t)
			p := New(Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, tt.secrets, ca, fixedDial(upstream.Listener.Addr().String()), nil, nil)
			tc := connectTLS(t, serveTrusting(t, p, upstream).Listener.Addr().String(), "example.com:443", "example.com", rootsFor(t, ca))
			defer func() { _ = tc.Close() }()
			_ = tc.SetDeadline(time.Now().Add(3 * time.Second))

			upload := strings.Repeat("u", 64<<10)
			if _, err := fmt.Fprintf(tc, "POST %s HTTP/1.1\r\nHost: example.com\r\nContent-Length: %d\r\n\r\n%s", tt.target, len(upload), upload[:1<<10]); err != nil {
				t.Fatalf("write the request head: %v", err)
			}
			sent := 1 << 10
			var stop atomic.Bool
			var wg sync.WaitGroup
			wg.Go(func() {
				for ; sent < len(upload) && !stop.Load(); sent += 1 << 10 {
					time.Sleep(5 * time.Millisecond)
					if _, err := io.WriteString(tc, upload[sent:sent+1<<10]); err != nil {
						return
					}
				}
			})
			br := bufio.NewReader(tc)
			resp, err := http.ReadResponse(br, nil)
			stop.Store(true)
			wg.Wait()
			if err != nil {
				t.Fatalf("read response: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.ContentLength != tt.guestLength {
				t.Errorf("reply length %d, want %d", resp.ContentLength, tt.guestLength)
			}
			if body, err := io.ReadAll(resp.Body); err != nil || string(body) != reply || !resp.Close {
				t.Errorf("a guest that stopped sending read %d of %d reply bytes, err %v, Connection: close %t; want the whole reply and a close", len(body), len(reply), err, resp.Close)
			}
			if _, err := io.WriteString(tc, upload[sent:]); err != nil {
				t.Fatalf("write the rest of the upload: %v", err)
			}
			if _, err := br.ReadByte(); !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
				t.Errorf("after the reply and the rest of the upload the connection gave %v, want it closed", err)
			}
		})
	}
}

func TestAGuestConnectionServesTheNextRequestAfterAFullySentUpload(t *testing.T) {
	upload := strings.Repeat("u", 16<<10)
	for _, tt := range []struct {
		name, framing, body string
	}{
		{"a declared length", fmt.Sprintf("Content-Length: %d", len(upload)), upload},
		{"a chunked upload", "Transfer-Encoding: chunked", fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", len(upload), upload)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				_, _ = fmt.Fprintf(w, "%s %d", r.Method, len(body))
			}))
			t.Cleanup(upstream.Close)
			p := New(Policy{Allow: []Rule{{Host: "example.com"}}}, nil, nil, fixedDial(upstream.Listener.Addr().String()), nil, nil)
			conn, err := net.Dial("tcp", serveFront(t, p).Listener.Addr().String())
			if err != nil {
				t.Fatalf("dial proxy: %v", err)
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
			br := bufio.NewReader(conn)

			if _, err = fmt.Fprintf(conn, "POST http://example.com/up HTTP/1.1\r\nHost: example.com\r\n%s\r\n\r\n%s", tt.framing, tt.body); err != nil {
				t.Fatalf("write the upload: %v", err)
			}
			if r := readReply(t, br, nil); r.body != fmt.Sprintf("POST %d", len(upload)) || r.err != nil || r.close {
				t.Fatalf("upload reply %q, read error %v, Connection: close %t; want the whole upload seen and the connection kept", r.body, r.err, r.close)
			}
			if _, err = io.WriteString(conn, "GET http://example.com/next HTTP/1.1\r\nHost: example.com\r\n\r\n"); err != nil {
				t.Fatalf("write the next request: %v", err)
			}
			if r := readReply(t, br, nil); r.status != http.StatusOK || r.body != "GET 0" || r.err != nil {
				t.Errorf("next request on the connection got %d %q, read error %v; want 200 GET 0", r.status, r.body, r.err)
			}
		})
	}
}

func TestA502BeforeTheUploadEndsAnnouncesTheClose(t *testing.T) {
	for _, tt := range []struct {
		name, target string
		intercept    bool
	}{
		{"forward", "http://example.com/up", false},
		{"intercepted", "/up", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var conn net.Conn
			if tt.intercept {
				ca := testCA(t)
				p := New(Policy{Allow: []Rule{{Host: "example.com", Intercept: InterceptAlways}}}, nil, ca, fixedDial("127.0.0.1:1"), nil, nil)
				conn = connectTLS(t, serveFront(t, p).Listener.Addr().String(), "example.com:443", "example.com", rootsFor(t, ca))
			} else {
				p := New(Policy{Allow: []Rule{{Host: "example.com"}}}, nil, nil, fixedDial("127.0.0.1:1"), nil, nil)
				var err error
				if conn, err = net.Dial("tcp", serveFront(t, p).Listener.Addr().String()); err != nil {
					t.Fatalf("dial proxy: %v", err)
				}
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

			if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: example.com\r\nContent-Length: %d\r\n\r\n%s", tt.target, 512<<10, strings.Repeat("u", 1<<10)); err != nil {
				t.Fatalf("write the request head: %v", err)
			}
			if r := readReply(t, bufio.NewReader(conn), nil); r.status != http.StatusBadGateway || !r.close {
				t.Errorf("reply %d, Connection: close %t; want a 502 that announces the close", r.status, r.close)
			}
		})
	}
}

func TestInterceptRefusesAnInnerHeaderPastTheCap(t *testing.T) {
	p, guestRoots, upstream := interceptProxy(t, Rule{Host: "example.com", Intercept: InterceptAlways}, nil)
	tc := connectTLS(t, serveTrusting(t, p, upstream).Listener.Addr().String(), "example.com:443", "example.com", guestRoots)
	defer func() { _ = tc.Close() }()
	req := newRequest(t, http.MethodGet, "/x", "")
	req.Header.Set("X-Big", strings.Repeat("a", 100<<10))
	if got := send(t, tc, req).status; got != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("a 100 KiB inner header answered %d, want 431", got)
	}
}

func TestInterceptResumesTheGuestsTLSSession(t *testing.T) {
	p, guestRoots, upstream := interceptProxy(t, Rule{Host: "example.com", Intercept: InterceptAlways}, nil)
	front := serveTrusting(t, p, upstream)
	cache := tls.NewLRUClientSessionCache(4)
	for i := range 2 {
		tc := connectTLSCached(t, front.Listener.Addr().String(), "example.com:443", "example.com", guestRoots, cache)
		resp := roundTripTLS(t, tc, http.MethodGet)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resumed := tc.ConnectionState().DidResume; resumed != (i == 1) {
			t.Errorf("connection %d resumed=%v, want only the second to resume", i, resumed)
		}
		_ = tc.Close()
	}
}

type echoed struct {
	Key, Empty, Query, Body string
	Length                  int64
}

type echoReply struct {
	status int
	header http.Header
	body   string
	err    error
	close  bool
}

// seen's hex report survives the scrub; the query reflected after it does not.
func (r echoReply) seen(t *testing.T) (echoed, string) {
	t.Helper()
	report, reflected, _ := strings.Cut(r.body, "\n")
	var e echoed
	if raw, err := hex.DecodeString(report); r.err != nil || err != nil || json.Unmarshal(raw, &e) != nil {
		t.Fatalf("echo report %q, read error %v", r.body, r.err)
	}
	return e, reflected
}

type earlyConn struct {
	net.Conn
	preamble string
	answered bool
}

func (c *earlyConn) Write(b []byte) (int, error) {
	if c.preamble == "" {
		return c.Conn.Write(b)
	}
	if _, err := io.WriteString(c.Conn, c.preamble+string(b)); err != nil {
		return 0, err
	}
	c.preamble = ""
	return len(b), nil
}

func (c *earlyConn) Read(b []byte) (int, error) {
	if !c.answered {
		var head strings.Builder
		var one [1]byte
		for !strings.HasSuffix(head.String(), "\r\n\r\n") {
			if _, err := io.ReadFull(c.Conn, one[:]); err != nil {
				return 0, err
			}
			head.WriteByte(one[0])
		}
		c.answered = true
	}
	return c.Conn.Read(b)
}

func interceptProxy(t *testing.T, rule Rule, events chan Event) (*Proxy, *x509.CertPool, *httptest.Server) {
	t.Helper()
	return interceptProxyPolicy(t, Policy{Allow: []Rule{rule}}, events)
}

func interceptProxyPolicy(t *testing.T, policy Policy, events chan Event) (*Proxy, *x509.CertPool, *httptest.Server) {
	t.Helper()
	return interceptProxySecrets(t, policy, fakeSecrets{"gh": {"Authorization", "Bearer SECRET"}}, events)
}

func interceptProxySecrets(t *testing.T, policy Policy, secrets Secrets, events chan Event) (*Proxy, *x509.CertPool, *httptest.Server) {
	t.Helper()
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Auth-Seen", r.Header.Get("Authorization"))
		w.Header().Set("X-Host-Seen", r.Host)
		w.Header().Set("X-Encoding-Seen", r.Header.Get("Accept-Encoding"))
		if r.URL.Path == "/range" {
			http.ServeContent(w, r, "", time.Time{}, strings.NewReader(r.URL.Query().Get("api_key")))
			return
		}
		if r.URL.Path != "/echo" {
			_, _ = io.WriteString(w, "hello")
			return
		}
		body, _ := io.ReadAll(r.Body)
		var out io.Writer = w
		switch coded := r.URL.Query().Get("coded"); {
		case coded == "identity":
			w.Header().Set("Content-Encoding", "identity")
		case coded == "gzip" || strings.Contains(r.Header.Get("Accept-Encoding"), "gzip"):
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w)
			defer func() { _ = gz.Close() }()
			out = gz
		}
		w.Header().Set("Location", "/next?"+r.URL.RawQuery)
		report, _ := json.Marshal(echoed{Key: r.Header.Get("X-Api-Key"), Empty: r.Header.Get("X-Empty"), Query: r.URL.RawQuery, Body: string(body), Length: r.ContentLength})
		_, _ = fmt.Fprintf(out, "%x\n%s", report, r.URL.RawQuery)
	}))
	t.Cleanup(upstream.Close)

	ca := testCA(t)
	audit := func(ev Event) {
		if events != nil {
			events <- ev
		}
	}
	p := New(policy, secrets, ca, fixedDial(upstream.Listener.Addr().String()), audit, nil)

	return p, rootsFor(t, ca), upstream
}

func rootsFor(tb testing.TB, ca *CA) *x509.CertPool {
	tb.Helper()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca.CertPEM()) {
		tb.Fatal("guest trust: append ca cert")
	}
	return roots
}

func serveTrusting(t *testing.T, p *Proxy, upstream *httptest.Server) *httptest.Server {
	t.Helper()
	p.pools.Load().mitm.TLSClientConfig.RootCAs = trustUpstream(upstream)
	return serveFront(t, p)
}

func trustUpstream(upstream *httptest.Server) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(upstream.Certificate())
	return pool
}

func connectTLS(tb testing.TB, proxyAddr, target, serverName string, roots *x509.CertPool) *tls.Conn {
	tb.Helper()
	return connectTLSCached(tb, proxyAddr, target, serverName, roots, nil)
}

func connectTLSCached(tb testing.TB, proxyAddr, target, serverName string, roots *x509.CertPool, cache tls.ClientSessionCache) *tls.Conn {
	tb.Helper()
	conn := dialConnect(tb, proxyAddr, target)
	if status := readPreamble(tb, conn); !strings.Contains(status, "200") {
		tb.Fatalf("CONNECT status = %q, want 200", status)
	}
	tc := tls.Client(conn, &tls.Config{ServerName: serverName, RootCAs: roots, ClientSessionCache: cache})
	if err := tc.Handshake(); err != nil {
		tb.Fatalf("guest tls handshake: %v", err)
	}
	return tc
}

func roundTripTLS(t *testing.T, tc *tls.Conn, method string) *http.Response {
	t.Helper()
	return roundTripTLSHost(t, tc, method, "")
}

func roundTripTLSHost(t *testing.T, tc *tls.Conn, method, host string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "https://example.com/x", nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if host != "" {
		req.Host = host
	}
	if err = req.Write(tc); err != nil {
		t.Fatalf("write request: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(tc), req)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp
}

func newRequest(tb testing.TB, method, target, body string) *http.Request {
	tb.Helper()
	req, err := http.NewRequestWithContext(tb.Context(), method, "https://example.com"+target, strings.NewReader(body))
	if err != nil {
		tb.Fatalf("build request: %v", err)
	}
	return req
}

func send(t *testing.T, tc *tls.Conn, req *http.Request) echoReply {
	t.Helper()
	if err := req.Write(tc); err != nil {
		t.Fatalf("write request: %v", err)
	}
	return readReply(t, bufio.NewReader(tc), req)
}

func readReply(t *testing.T, br *bufio.Reader, req *http.Request) echoReply {
	t.Helper()
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return echoReply{status: resp.StatusCode, header: resp.Header, body: string(body), err: err, close: resp.Close}
}

func chunked(chunks ...string) io.Reader {
	readers := make([]io.Reader, len(chunks))
	for i, c := range chunks {
		readers[i] = strings.NewReader(c)
	}
	return io.MultiReader(readers...)
}

func readPreamble(tb testing.TB, conn net.Conn) string {
	tb.Helper()
	var sb strings.Builder
	var b [1]byte
	for sb.Len() < 512 {
		if _, err := io.ReadFull(conn, b[:]); err != nil {
			tb.Fatalf("read CONNECT preamble: %v", err)
		}
		sb.WriteByte(b[0])
		if strings.HasSuffix(sb.String(), "\r\n\r\n") {
			break
		}
	}
	return sb.String()
}
