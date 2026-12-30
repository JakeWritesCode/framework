// Package authtest provides an in-process OIDC provider for auth tests. It
// signs RS256 ID/access tokens and serves discovery, JWKS, authorize and token
// endpoints; production uses Logto.
package authtest

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"time"
)

type User struct {
	Subject string
	Email   string
	Name    string
}

type codeRecord struct {
	user      User
	clientID  string
	nonce     string
	challenge string
	method    string
	redirect  string
}

type Provider struct {
	Server       *httptest.Server
	Issuer       string
	ClientID     string
	ClientSecret string
	Key          *rsa.PrivateKey

	mu            sync.Mutex
	codes         map[string]codeRecord
	users         map[string]User
	nonceOverride string
	discoveryGate <-chan struct{}
	tokenGate     <-chan struct{}
	jwksGate      <-chan struct{}
}

// New starts a test OIDC provider. Register users with AddUser.
func New(clientID, clientSecret string) *Provider {
	return newProvider("127.0.0.1:0", clientID, clientSecret)
}

// NewPublic starts a test OIDC provider listening on all interfaces for
// container tests. Call SetPublicBaseURL with the URL containers can reach.
func NewPublic(clientID, clientSecret string) *Provider {
	return newProvider("0.0.0.0:0", clientID, clientSecret)
}

func newProvider(address, clientID, clientSecret string) *Provider {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	p := &Provider{
		ClientID: clientID, ClientSecret: clientSecret, Key: key,
		codes: map[string]codeRecord{}, users: map[string]User{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/oidc/.well-known/openid-configuration", p.discovery)
	mux.HandleFunc("/jwks", p.jwks)
	mux.HandleFunc("/authorize", p.authorize)
	mux.HandleFunc("/token", p.token)
	mux.HandleFunc("/logout", p.logout)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		panic(err)
	}
	serverURL := "http://" + listener.Addr().String()
	p.Issuer = serverURL + "/oidc"
	p.Server = httptest.NewUnstartedServer(mux)
	_ = p.Server.Listener.Close()
	p.Server.Listener = listener
	p.Server.Start()
	return p
}

// SetPublicBaseURL rewrites discovery and JWKS URLs to the base URL that
// external containers use to reach this provider.
func (p *Provider) SetPublicBaseURL(baseURL string) {
	baseURL = strings.TrimRight(baseURL, "/")
	p.Server.URL = baseURL
	p.Issuer = baseURL + "/oidc"
}

// Port returns the provider's listening TCP port.
func (p *Provider) Port() int {
	if addr, ok := p.Server.Listener.Addr().(*net.TCPAddr); ok {
		return addr.Port
	}
	return 0
}

func (p *Provider) Close() { p.Server.Close() }

func (p *Provider) AddUser(u User) { p.mu.Lock(); p.users[u.Subject] = u; p.mu.Unlock() }

// SetDiscoveryGate blocks discovery until gate is closed or the request ends.
func (p *Provider) SetDiscoveryGate(gate <-chan struct{}) {
	p.mu.Lock()
	p.discoveryGate = gate
	p.mu.Unlock()
}

// SetTokenGate blocks token exchange until gate is closed or the request ends.
func (p *Provider) SetTokenGate(gate <-chan struct{}) {
	p.mu.Lock()
	p.tokenGate = gate
	p.mu.Unlock()
}

// SetJWKSGate blocks JWKS serving until gate is closed or the request ends.
func (p *Provider) SetJWKSGate(gate <-chan struct{}) {
	p.mu.Lock()
	p.jwksGate = gate
	p.mu.Unlock()
}

func waitGate(r *http.Request, gate <-chan struct{}) bool {
	if gate == nil {
		return true
	}
	select {
	case <-gate:
		return true
	case <-r.Context().Done():
		return false
	}
}

// SetNonceOverride replaces the nonce in ID tokens until cleared.
func (p *Provider) SetNonceOverride(nonce string) {
	p.mu.Lock()
	p.nonceOverride = nonce
	p.mu.Unlock()
}

func (p *Provider) discovery(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	gate := p.discoveryGate
	p.mu.Unlock()
	if !waitGate(r, gate) {
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"issuer":                                p.Issuer,
		"authorization_endpoint":                p.Server.URL + "/authorize",
		"token_endpoint":                        p.Server.URL + "/token",
		"jwks_uri":                              p.Server.URL + "/jwks",
		"end_session_endpoint":                  p.Server.URL + "/logout",
		"response_types_supported":              []string{"code"},
		"id_token_signing_alg_values_supported": []string{"RS256"},
		"subject_types_supported":               []string{"public"},
		"code_challenge_methods_supported":      []string{"S256"},
	})
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func (p *Provider) jwks(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	gate := p.jwksGate
	p.mu.Unlock()
	if !waitGate(r, gate) {
		return
	}
	n := b64(p.Key.N.Bytes())
	e := b64(big.NewInt(int64(p.Key.E)).Bytes())
	_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{{
		"kty": "RSA", "kid": "test", "use": "sig", "alg": "RS256", "n": n, "e": e,
	}}})
}

func (p *Provider) sign(claims map[string]any) (string, error) {
	header, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": "test"})
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	input := b64(header) + "." + b64(payload)
	digest := sha256.Sum256([]byte(input))
	sig, err := rsa.SignPKCS1v15(rand.Reader, p.Key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return input + "." + b64(sig), nil
}

func (p *Provider) authorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("client_id") != p.ClientID || q.Get("redirect_uri") == "" {
		http.Error(w, "invalid client", http.StatusBadRequest)
		return
	}
	if q.Get("response_type") != "code" ||
		q.Get("code_challenge") == "" ||
		q.Get("code_challenge_method") != "S256" {
		http.Error(w, "invalid authorization request", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	user, ok := p.users[q.Get("login_hint")]
	if !ok {
		for _, u := range p.users {
			user = u
			ok = true
			break
		}
	}
	p.mu.Unlock()
	if !ok {
		http.Error(w, "no test user", http.StatusBadRequest)
		return
	}
	code := random()
	p.mu.Lock()
	p.codes[code] = codeRecord{
		user: user, clientID: q.Get("client_id"), nonce: q.Get("nonce"),
		challenge: q.Get("code_challenge"), method: q.Get("code_challenge_method"),
		redirect: q.Get("redirect_uri"),
	}
	p.mu.Unlock()
	u, _ := url.Parse(q.Get("redirect_uri"))
	qq := u.Query()
	qq.Set("code", code)
	qq.Set("state", q.Get("state"))
	u.RawQuery = qq.Encode()
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func random() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return b64(b)
}

func (p *Provider) token(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	gate := p.tokenGate
	p.mu.Unlock()
	if !waitGate(r, gate) {
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id, secret, _ := r.BasicAuth()
	if id == "" {
		id = r.FormValue("client_id")
		secret = r.FormValue("client_secret")
	}
	if id != p.ClientID || (p.ClientSecret != "" && secret != p.ClientSecret) {
		http.Error(w, "invalid client", http.StatusUnauthorized)
		return
	}
	p.mu.Lock()
	rec, ok := p.codes[r.FormValue("code")]
	if ok {
		delete(p.codes, r.FormValue("code"))
	}
	p.mu.Unlock()
	if !ok {
		http.Error(w, "invalid code", http.StatusBadRequest)
		return
	}
	if r.FormValue("redirect_uri") != rec.redirect {
		http.Error(w, "invalid redirect_uri", http.StatusBadRequest)
		return
	}
	if rec.challenge == "" || rec.method != "S256" {
		http.Error(w, "invalid pkce", http.StatusBadRequest)
		return
	}
	verifier := r.FormValue("code_verifier")
	sum := sha256.Sum256([]byte(verifier))
	if rec.challenge != b64(sum[:]) {
		http.Error(w, "invalid pkce", http.StatusBadRequest)
		return
	}
	now := time.Now()
	nonce := rec.nonce
	p.mu.Lock()
	if p.nonceOverride != "" {
		nonce = p.nonceOverride
	}
	p.mu.Unlock()
	idTok, err := p.sign(map[string]any{
		"iss": p.Issuer, "sub": rec.user.Subject, "aud": p.ClientID,
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(),
		"nonce": nonce, "email": rec.user.Email, "name": rec.user.Name,
		"email_verified": true,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	access, _ := p.sign(map[string]any{
		"iss": p.Issuer, "sub": rec.user.Subject, "aud": p.ClientID,
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(),
	})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"access_token": access, "token_type": "Bearer", "expires_in": 600,
		"id_token": idTok, "refresh_token": random(), "scope": "openid profile email",
	})
}

func (p *Provider) logout(w http.ResponseWriter, r *http.Request) {
	if target := r.URL.Query().Get("post_logout_redirect_uri"); target != "" {
		http.Redirect(w, r, target, http.StatusFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// MintAccessToken signs a resource-bound access token for tests.
func (p *Provider) MintAccessToken(subject, clientID, audience string, scopes []string, expiry time.Time) string {
	return p.MintAccessTokenIssuer(p.Issuer, subject, clientID, audience, scopes, expiry)
}

// MintAccessTokenIssuer is MintAccessToken with an arbitrary issuer claim for
// negative issuer tests.
func (p *Provider) MintAccessTokenIssuer(issuer, subject, clientID, audience string, scopes []string, expiry time.Time) string {
	claims := map[string]any{
		"iss": issuer, "sub": subject, "client_id": clientID, "aud": audience,
		"iat": time.Now().Unix(), "exp": expiry.Unix(), "scope": strings.Join(scopes, " "),
	}
	tok, err := p.sign(claims)
	if err != nil {
		panic(err)
	}
	return tok
}

// MintIDToken signs an ID token with no scope claim for negative tests.
func (p *Provider) MintIDToken(subject, audience string) string {
	now := time.Now()
	tok, err := p.sign(map[string]any{
		"iss": p.Issuer, "sub": subject, "aud": audience,
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(),
	})
	if err != nil {
		panic(fmt.Sprint(err))
	}
	return tok
}
