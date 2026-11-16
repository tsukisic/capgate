// Package ui serves the embedded control panel.
package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

//go:embed all:dist
var files embed.FS

// Mount registers the panel independently of the gateway JSON routes.
func Mount(router *gin.Engine) {
	dist, err := fs.Sub(files, "dist")
	if err != nil {
		panic(err)
	}
	handler := newHandler(dist)
	router.GET("/ui", gin.WrapH(handler))
	router.GET("/ui/*path", gin.WrapH(handler))
}

func newHandler(dist fs.FS) http.Handler {
	fileServer := http.FileServer(http.FS(dist))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := fs.Stat(dist, "index.html"); err != nil {
			http.Error(w, "Control panel is not built. Run npm ci && npm run build in web/.", http.StatusServiceUnavailable)
			return
		}
		name := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/ui"), "/")
		if name == ".gitkeep" {
			http.NotFound(w, r)
			return
		}
		if info, err := fs.Stat(dist, name); err == nil && !info.IsDir() {
			request := r.Clone(r.Context())
			request.URL.Path = "/" + name
			fileServer.ServeHTTP(w, request)
			return
		}
		index, err := fs.ReadFile(dist, "index.html")
		if err != nil {
			http.Error(w, "Control panel unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(index)
	})
}
