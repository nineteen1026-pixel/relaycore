package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"relaycore"
	"relaycore/internal/delivery"
	"relaycore/internal/dispatcher"
	"relaycore/internal/httpapi"
	"relaycore/internal/registry"
	"relaycore/internal/webui"
)

const DefaultAddr = "127.0.0.1:8090"

type Options struct {
	Registry *registry.Registry
	Client   delivery.Client
	Parallel int
}

type Server struct {
	dispatcher *dispatcher.Dispatcher
	handler    http.Handler
}

func New(options Options) (*Server, error) {
	d, err := dispatcher.New(dispatcher.Options{Registry: options.Registry, Client: options.Client, MaxParallel: options.Parallel})
	if err != nil {
		return nil, err
	}
	api, err := httpapi.New(d)
	if err != nil {
		return nil, err
	}
	ui, err := webui.New(relaycore.WebFS, relaycore.WebRoot)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/api/", api.Handler())
	mux.Handle("/", ui)
	return &Server{dispatcher: d, handler: accessLog(mux)}, nil
}

func (s *Server) Dispatcher() *dispatcher.Dispatcher { return s.dispatcher }
func (s *Server) Handler() http.Handler              { return s.handler }

func (s *Server) Serve(ctx context.Context, addr string) error {
	if addr == "" {
		addr = DefaultAddr
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	httpServer := &http.Server{Handler: s.handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- httpServer.Serve(listener) }()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("server: shutdown: %w", err)
		}
		err := <-errCh
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}
