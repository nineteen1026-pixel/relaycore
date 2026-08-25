package webui

import (
	"errors"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

type Handler struct {
	files http.Handler
	root  fs.FS
}

func New(source fs.FS, root string) (*Handler, error) {
	if source == nil {
		return nil, errors.New("webui: source filesystem is required")
	}
	if root == "" {
		root = "."
	}
	sub, err := fs.Sub(source, root)
	if err != nil {
		return nil, err
	}
	if _, err := fs.Stat(sub, "index.html"); err != nil {
		return nil, errors.New("webui: index.html is missing")
	}
	return &Handler{files: http.FileServer(http.FS(sub)), root: sub}, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	clean := path.Clean("/" + r.URL.Path)
	if clean == "/" {
		r.URL.Path = "/"
		h.files.ServeHTTP(w, r)
		return
	}
	name := strings.TrimPrefix(clean, "/")
	if _, err := fs.Stat(h.root, name); err != nil {
		http.NotFound(w, r)
		return
	}
	if strings.HasSuffix(name, ".html") {
		w.Header().Set("Cache-Control", "no-cache")
	} else {
		w.Header().Set("Cache-Control", "public, max-age=300")
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	r.URL.Path = clean
	h.files.ServeHTTP(w, r)
}
