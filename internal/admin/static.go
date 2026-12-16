package admin

import (
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
)

const fallbackUIHTML = `<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Tachyon UI</title></head><body><main><h1>UI not built, run make web</h1></main></body></html>`

// StaticHandler serves the embedded Admin UI at /ui/ with SPA fallback,
// cache headers, and strict security headers.
func StaticHandler(uiFS fs.FS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setUISecurityHeaders(w)

		if uiFS == nil || !fileExists(uiFS, "index.html") {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, fallbackUIHTML)
			return
		}

		reqPath := strings.TrimPrefix(r.URL.Path, "/ui")
		reqPath = strings.TrimPrefix(reqPath, "/")
		clean := path.Clean(reqPath)
		if clean == "." || clean == "" || clean == "index.html" {
			serveUIFile(w, r, uiFS, "index.html", false)
			return
		}

		if fileExists(uiFS, clean) {
			serveUIFile(w, r, uiFS, clean, true)
			return
		}

		// SPA fallback for client-side routes under /ui/.
		serveUIFile(w, r, uiFS, "index.html", false)
	})
}

func setUISecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

func fileExists(fsys fs.FS, name string) bool {
	info, err := fs.Stat(fsys, name)
	return err == nil && !info.IsDir()
}

func serveUIFile(w http.ResponseWriter, r *http.Request, fsys fs.FS, name string, immutable bool) {
	f, err := fsys.Open(name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer func() { _ = f.Close() }()

	if immutable {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		w.Header().Set("Cache-Control", "no-cache")
	}

	if ext := path.Ext(name); ext != "" {
		if ct := mime.TypeByExtension(ext); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
	}

	if rs, ok := f.(io.ReadSeeker); ok {
		info, _ := f.Stat()
		var modTime = info.ModTime()
		http.ServeContent(w, r, name, modTime, rs)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, f)
}
