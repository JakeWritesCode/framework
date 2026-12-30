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
}

// New starts a test OIDC provider. Register users with AddUser.
func New(clientID, clientSecret string) *Provider {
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
	mux.HandleFunc("/logout", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	p.Server = httptest.NewServer(mux)
	p.Issuer = p.Server.URL + "/oidc"
	return p
}

func (p *Provider) Close() { p.Server.Close() }

func (p *Provider) AddUser(u User) { p.mu.Lock(); p.users[u.Subject] = u; p.mu.Unlock() }

// SetNonceOverride replaces the nonce in ID tokens until cleared.
func (p *Provider) SetNonceOverride(nonce string) {
	p.mu.Lock()
	p.nonceOverride = nonce
	p.mu.Unlock()
}

func (p *Provider) discovery(w http.ResponseWriter, _ *http.Request) {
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

func (p *Provider) jwks(w http.ResponseWriter, _ *http.Request) {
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
		challenge: q.Get("code_challenge"), redirect: q.Get("redirect_uri"),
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
	verifier := r.FormValue("code_verifier")
	sum := sha256.Sum256([]byte(verifier))
	if rec.challenge != "" && rec.challenge != b64(sum[:]) {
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
