package admin_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"

	"github.com/fluxaro/tachyon/internal/admin"
	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/gateway"
	"github.com/fluxaro/tachyon/web"
)

func TestStaticHandlerUIAndFallback(t *testing.T) {
	t.Parallel()

	// Real embedded web/dist from `make web`.
	h := admin.StaticHandler(web.FS())
	gw := gateway.NewServer(gateway.Deps{UI: h}, config.ServerConfig{MaxBodyBytes: 1 << 20})

	// 1. GET / with Accept: text/html redirects to /ui/
	reqRoot := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	reqRoot.Header.Set("Accept", "text/html,application/xhtml+xml")
	rrRoot := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rrRoot, reqRoot)
	assert.Equal(t, http.StatusFound, rrRoot.Code)
	assert.Equal(t, "/ui/", rrRoot.Header().Get("Location"))

	// 2. GET /ui/ serves index.html with no-cache and security headers
	rrUI := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rrUI, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/ui/", nil))
	assert.Equal(t, http.StatusOK, rrUI.Code)
	assert.Equal(t, "no-cache", rrUI.Header().Get("Cache-Control"))
	assert.Equal(t, "default-src 'self'; frame-ancestors 'none'", rrUI.Header().Get("Content-Security-Policy"))
	assert.Equal(t, "nosniff", rrUI.Header().Get("X-Content-Type-Options"))
	assert.Equal(t, "no-referrer", rrUI.Header().Get("Referrer-Policy"))
	assert.Contains(t, rrUI.Body.String(), "Tachyon Admin")

	// 3. SPA fallback under /ui/unknown/route
	rrSPA := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rrSPA, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/ui/providers", nil))
	assert.Equal(t, http.StatusOK, rrSPA.Code)
	assert.Equal(t, "no-cache", rrSPA.Header().Get("Cache-Control"))
	assert.Contains(t, rrSPA.Body.String(), "Tachyon Admin")

	// 4. Static hashed asset gets immutable cache header
	memFS := fstest.MapFS{
		"index.html":        {Data: []byte("<html>ok</html>")},
		"assets/app-123.js": {Data: []byte("console.log(1)")},
	}
	hMem := admin.StaticHandler(memFS)
	rrAsset := httptest.NewRecorder()
	hMem.ServeHTTP(rrAsset, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/ui/assets/app-123.js", nil))
	assert.Equal(t, http.StatusOK, rrAsset.Code)
	assert.Equal(t, "public, max-age=31536000, immutable", rrAsset.Header().Get("Cache-Control"))

	// 5. Unbuilt FS serves friendly fallback page
	unbuilt := admin.StaticHandler(fstest.MapFS{".gitkeep": {Data: nil}})
	rrUnbuilt := httptest.NewRecorder()
	unbuilt.ServeHTTP(rrUnbuilt, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/ui/", nil))
	assert.Equal(t, http.StatusOK, rrUnbuilt.Code)
	assert.Contains(t, rrUnbuilt.Body.String(), "UI not built, run make web")
}
