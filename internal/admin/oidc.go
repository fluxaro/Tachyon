package admin

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
)

const (
	oidcSessionCookie = "tachyon_session"
	oidcStateCookie   = "tachyon_oidc_state"
)

// OIDCHandler implements standard OIDC Authorization Code SSO for /ui/.
type OIDCHandler struct {
	cfg    config.OIDCConfig
	secret []byte
	client *http.Client
	clock  func() time.Time
}

// NewOIDCHandler creates an OIDCHandler from cfg.
func NewOIDCHandler(cfg config.OIDCConfig, clock func() time.Time) *OIDCHandler {
	if clock == nil {
		clock = time.Now
	}
	secret := []byte(cfg.CookieSecret)
	if len(secret) == 0 {
		secret = make([]byte, 32)
		_, _ = rand.Read(secret)
	}
	return &OIDCHandler{
		cfg:    cfg,
		secret: secret,
		client: &http.Client{Timeout: 5 * time.Second},
		clock:  clock,
	}
}

type oidcDiscovery struct {
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserinfoEndpoint      string `json:"userinfo_endpoint"`
}

func (o *OIDCHandler) discover(ctx context.Context) (oidcDiscovery, error) {
	u := strings.TrimRight(o.cfg.IssuerURL, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return oidcDiscovery{}, err
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return oidcDiscovery{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return oidcDiscovery{}, fmt.Errorf("oidc discovery status %d", resp.StatusCode)
	}
	var doc oidcDiscovery
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return oidcDiscovery{}, err
	}
	return doc, nil
}

func (o *OIDCHandler) handleLogin(w http.ResponseWriter, r *http.Request) {
	if o == nil || !o.cfg.Enabled {
		writeError(w, http.StatusNotFound, "invalid_request_error", "oidc_disabled", "OIDC login is not enabled")
		return
	}
	doc, err := o.discover(r.Context())
	if err != nil || doc.AuthorizationEndpoint == "" {
		writeError(w, http.StatusBadGateway, "server_error", "oidc_discovery_failed", "failed to discover OIDC endpoints")
		return
	}

	var stateBytes [16]byte
	_, _ = rand.Read(stateBytes[:])
	state := hex.EncodeToString(stateBytes[:])
	http.SetCookie(w, &http.Cookie{ //nolint:gosec // Secure is conditional on HTTPS so local HTTP dev works
		Name:     oidcStateCookie,
		Value:    state,
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPS(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   300,
	})

	q := url.Values{}
	q.Set("response_type", "code")
	q.Set("client_id", o.cfg.ClientID)
	q.Set("redirect_uri", o.cfg.RedirectURL)
	q.Set("scope", "openid email profile")
	q.Set("state", state)
	http.Redirect(w, r, doc.AuthorizationEndpoint+"?"+q.Encode(), http.StatusFound)
}

func (o *OIDCHandler) handleCallback(w http.ResponseWriter, r *http.Request) {
	if o == nil || !o.cfg.Enabled {
		writeError(w, http.StatusNotFound, "invalid_request_error", "oidc_disabled", "OIDC login is not enabled")
		return
	}
	stateCookie, err := r.Cookie(oidcStateCookie)
	if err != nil || stateCookie.Value == "" || stateCookie.Value != r.URL.Query().Get("state") {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_state", "invalid OIDC state")
		return
	}
	code := r.URL.Query().Get("code")
	if code == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "missing_code", "missing authorization code")
		return
	}

	doc, err := o.discover(r.Context())
	if err != nil || doc.TokenEndpoint == "" {
		writeError(w, http.StatusBadGateway, "server_error", "oidc_discovery_failed", "failed to discover OIDC endpoints")
		return
	}

	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", o.cfg.RedirectURL)
	form.Set("client_id", o.cfg.ClientID)
	form.Set("client_secret", o.cfg.ClientSecret)

	tokReq, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, doc.TokenEndpoint, strings.NewReader(form.Encode()))
	tokReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokResp, err := o.client.Do(tokReq)
	if err != nil || tokResp.StatusCode != http.StatusOK {
		if tokResp != nil {
			_ = tokResp.Body.Close()
		}
		writeError(w, http.StatusBadGateway, "server_error", "oidc_token_failed", "failed to exchange OIDC code")
		return
	}
	defer func() { _ = tokResp.Body.Close() }()

	var tok struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(tokResp.Body).Decode(&tok); err != nil || tok.AccessToken == "" {
		writeError(w, http.StatusBadGateway, "server_error", "oidc_token_failed", "invalid OIDC token response")
		return
	}

	email, err := o.fetchUserEmail(r.Context(), doc.UserinfoEndpoint, tok.AccessToken)
	if err != nil || email == "" {
		writeError(w, http.StatusUnauthorized, "authentication_error", "oidc_userinfo_failed", "unable to determine user identity")
		return
	}
	if !o.isUserAllowed(email) {
		writeError(w, http.StatusForbidden, "authentication_error", "user_not_allowed", "user is not authorized for admin access")
		return
	}

	exp := o.clock().Add(24 * time.Hour).Unix()
	http.SetCookie(w, &http.Cookie{ //nolint:gosec // Secure is conditional on HTTPS so local HTTP dev works
		Name:     oidcSessionCookie,
		Value:    o.signSession(email, exp),
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPS(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   86400,
	})
	http.Redirect(w, r, "/ui/", http.StatusFound)
}

func (o *OIDCHandler) fetchUserEmail(ctx context.Context, endpoint, accessToken string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := o.client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("userinfo status %d", resp.StatusCode)
	}
	var info struct {
		Email string `json:"email"`
		Sub   string `json:"sub"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return "", err
	}
	if info.Email != "" {
		return info.Email, nil
	}
	return info.Sub, nil
}

func (o *OIDCHandler) isUserAllowed(email string) bool {
	if len(o.cfg.AllowedUsers) == 0 {
		return true
	}
	for _, u := range o.cfg.AllowedUsers {
		if strings.EqualFold(strings.TrimSpace(u), email) {
			return true
		}
	}
	return false
}

func (o *OIDCHandler) signSession(user string, exp int64) string {
	payload := base64.RawURLEncoding.EncodeToString([]byte(user + "|" + strconv.FormatInt(exp, 10)))
	mac := hmac.New(sha256.New, o.secret)
	mac.Write([]byte(payload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return payload + "." + sig
}

// verifySessionCookie validates the HMAC-signed session cookie and returns the user.
func (o *OIDCHandler) verifySessionCookie(r *http.Request) (string, bool) {
	if o == nil || !o.cfg.Enabled {
		return "", false
	}
	c, err := r.Cookie(oidcSessionCookie)
	if err != nil || c.Value == "" {
		return "", false
	}
	parts := strings.SplitN(c.Value, ".", 2)
	if len(parts) != 2 {
		return "", false
	}
	mac := hmac.New(sha256.New, o.secret)
	mac.Write([]byte(parts[0]))
	expectedSig := mac.Sum(nil)
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || !hmac.Equal(gotSig, expectedSig) {
		return "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", false
	}
	fields := strings.SplitN(string(raw), "|", 2)
	if len(fields) != 2 {
		return "", false
	}
	exp, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || o.clock().Unix() > exp {
		return "", false
	}
	return fields[0], true
}

func (o *OIDCHandler) handleLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{ //nolint:gosec // Secure is conditional on HTTPS so local HTTP dev works
		Name:     oidcSessionCookie,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPS(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "logged_out"})
}

func isHTTPS(r *http.Request) bool {
	return r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}
