package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"relaycore/internal/dispatcher"
	"relaycore/internal/model"
	"relaycore/internal/store"
)

type API struct{ dispatcher *dispatcher.Dispatcher }

func New(d *dispatcher.Dispatcher) (*API, error) {
	if d == nil {
		return nil, errors.New("httpapi: dispatcher is required")
	}
	return &API{dispatcher: d}, nil
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/health", a.health)
	mux.HandleFunc("/api/overview", a.overview)
	mux.HandleFunc("/api/endpoints", a.endpoints)
	mux.HandleFunc("/api/endpoints/", a.endpoint)
	mux.HandleFunc("/api/messages", a.messages)
	mux.HandleFunc("/api/deliveries", a.deliveries)
	mux.HandleFunc("/api/deliveries/", a.delivery)
	mux.HandleFunc("/api/drain", a.drain)
	mux.HandleFunc("/api/metrics", a.metrics)
	mux.HandleFunc("/api/logs", a.logs)
	return withJSON(mux)
}

func withJSON(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]any{"error": err.Error(), "status": status})
}

func decodeJSON(r *http.Request, value any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 2<<20))
	decoder.DisallowUnknownFields()
	return decoder.Decode(value)
}

func pathID(prefix, path string) string { return strings.Trim(strings.TrimPrefix(path, prefix), "/") }

func limitOf(r *http.Request, fallback, maximum int) int {
	value, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || value < 1 {
		return fallback
	}
	if value > maximum {
		return maximum
	}
	return value
}

func deliveryFilter(r *http.Request) store.Filter {
	return store.Filter{State: model.DeliveryState(r.URL.Query().Get("state")), EndpointID: r.URL.Query().Get("endpoint_id"), MessageID: r.URL.Query().Get("message_id")}
}
