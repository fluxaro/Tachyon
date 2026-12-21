package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/store"
)

type stubTeamStore struct {
	teams []store.Team
}

func (s *stubTeamStore) CreateTeam(_ context.Context, t *store.Team) error {
	t.ID = "team-1"
	s.teams = append(s.teams, *t)
	return nil
}
func (s *stubTeamStore) ListTeams(_ context.Context) ([]store.Team, error) {
	return s.teams, nil
}

func TestOIDCLoginCallbackAndTeams(t *testing.T) {
	t.Parallel()

	var idpURL string
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"authorization_endpoint": idpURL + "/authorize",
				"token_endpoint":         idpURL + "/token",
				"userinfo_endpoint":      idpURL + "/userinfo",
			})
		case "/token":
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "tok-123"})
		case "/userinfo":
			_ = json.NewEncoder(w).Encode(map[string]string{"email": "admin@example.com"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer idp.Close()
	idpURL = idp.URL

	ts := &stubTeamStore{}
	h := NewHandler(Deps{
		Enabled:        true,
		BootstrapToken: "secret-bootstrap",
		Teams:          ts,
		OIDC: config.OIDCConfig{
			Enabled:      true,
			IssuerURL:    idp.URL,
			ClientID:     "cid",
			ClientSecret: "csec",
			RedirectURL:  "http://localhost/admin/api/auth/oidc/callback",
			AllowedUsers: []string{"admin@example.com"},
			CookieSecret: "cookie-signing-key-32bytes-long!",
		},
	})

	// 1. Login redirects to IdP and sets state cookie.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/auth/oidc/login", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("login status = %d, want 302", rec.Code)
	}
	var stateCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == oidcStateCookie {
			stateCookie = c
		}
	}
	if stateCookie == nil {
		t.Fatal("missing oidc state cookie")
	}

	// 2. Callback exchanges code and sets session cookie.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/auth/oidc/callback?code=abc&state="+stateCookie.Value, nil)
	req.AddCookie(stateCookie)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("callback status = %d, want 302; body=%s", rec.Code, rec.Body.String())
	}
	var sessCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == oidcSessionCookie {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatal("missing oidc session cookie")
	}

	// 3. Create and list teams using OIDC session cookie (no bootstrap token).
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/admin/api/teams", strings.NewReader(`{"name":"Platform","budget_micro_usd":5000000}`))
	req.AddCookie(sessCookie)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create team status = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/admin/api/teams", nil)
	req.AddCookie(sessCookie)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Platform") {
		t.Fatalf("list teams status = %d body=%s", rec.Code, rec.Body.String())
	}
}
