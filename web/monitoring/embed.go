// Package web serves the Vite build embedded in the monitoring executable.
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

// Keep the Go module buildable before the first frontend build.
//
//go:embed [di]*
var files embed.FS

func Handler() http.Handler {
	root, _ := fs.Sub(files, "dist")
	if _, err := fs.Stat(root, "index.html"); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "Build the dashboard with make monitoring", 503)
		})
	}
	return http.FileServer(http.FS(root))
}
