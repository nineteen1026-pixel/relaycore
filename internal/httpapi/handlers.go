package httpapi

import (
	"errors"
	"net/http"
	"time"

	"relaycore/internal/dispatcher"
	"relaycore/internal/logbuf"
	"relaycore/internal/model"
	"relaycore/internal/registry"
	"relaycore/internal/store"
	"relaycore/internal/validate"
)

func (a *API) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "time": time.Now().UTC()})
}

func (a *API) overview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	deliveries := a.dispatcher.Store().List(store.Filter{})
	states := map[model.DeliveryState]int{}
	for _, item := range deliveries {
		states[item.State]++
	}
	writeJSON(w, http.StatusOK, map[string]any{"queue_depth": a.dispatcher.Queue().Len(), "endpoints": len(a.dispatcher.Registry().List()), "deliveries": len(deliveries), "states": states, "limiter": a.dispatcher.Limiter().Stats(), "events": a.dispatcher.Events().Stats(), "store": a.dispatcher.Store().Stats()})
}

func (a *API) endpoints(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"items": a.dispatcher.Registry().List()})
	case http.MethodPost:
		var endpoint model.Endpoint
		if err := decodeJSON(r, &endpoint); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if err := validate.Endpoint(endpoint); err != nil {
			writeError(w, http.StatusUnprocessableEntity, err)
			return
		}
		if err := a.dispatcher.Registry().Add(endpoint); err != nil {
			if errors.Is(err, registry.ErrDuplicate) {
				writeError(w, http.StatusConflict, err)
				return
			}
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		a.dispatcher.SyncLimits()
		writeJSON(w, http.StatusCreated, endpoint)
	default:
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
	}
}

func (a *API) endpoint(w http.ResponseWriter, r *http.Request) {
	id := pathID("/api/endpoints/", r.URL.Path)
	if id == "" {
		writeError(w, http.StatusNotFound, registry.ErrNotFound)
		return
	}
	switch r.Method {
	case http.MethodGet:
		endpoint, ok := a.dispatcher.Registry().Get(id)
		if !ok {
			writeError(w, http.StatusNotFound, registry.ErrNotFound)
			return
		}
		writeJSON(w, http.StatusOK, endpoint)
	case http.MethodPut:
		current, ok := a.dispatcher.Registry().Get(id)
		if !ok {
			writeError(w, http.StatusNotFound, registry.ErrNotFound)
			return
		}
		var endpoint model.Endpoint
		if err := decodeJSON(r, &endpoint); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if endpoint.ID != id {
			writeError(w, http.StatusBadRequest, errors.New("endpoint id does not match path"))
			return
		}
		endpoint.Secret = current.Secret
		if err := validate.Endpoint(endpoint); err != nil {
			writeError(w, http.StatusUnprocessableEntity, err)
			return
		}
		if err := a.dispatcher.Registry().Replace(endpoint); err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		a.dispatcher.SyncLimits()
		writeJSON(w, http.StatusOK, endpoint)
	case http.MethodDelete:
		if !a.dispatcher.Registry().Remove(id) {
			writeError(w, http.StatusNotFound, registry.ErrNotFound)
			return
		}
		a.dispatcher.SyncLimits()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
	}
}

func (a *API) messages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	var message model.Message
	if err := decodeJSON(r, &message); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	receipt, err := a.dispatcher.Submit(message)
	if err != nil {
		if errors.Is(err, dispatcher.ErrDuplicate) {
			writeError(w, http.StatusConflict, err)
			return
		}
		writeError(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusAccepted, receipt)
}

func (a *API) deliveries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	items := a.dispatcher.Store().List(deliveryFilter(r))
	limit := limitOf(r, 100, 500)
	if len(items) > limit {
		items = items[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (a *API) delivery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	id := pathID("/api/deliveries/", r.URL.Path)
	item, ok := a.dispatcher.Store().Get(id)
	if !ok {
		writeError(w, http.StatusNotFound, errors.New("delivery not found"))
		return
	}
	writeJSON(w, http.StatusOK, item)
}

func (a *API) drain(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	processed, err := a.dispatcher.RunUntilIdle(r.Context(), limitOf(r, 1000, 10000))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"processed": processed, "queue_depth": a.dispatcher.Queue().Len()})
}

func (a *API) metrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	writeJSON(w, http.StatusOK, a.dispatcher.Metrics().Snapshot())
}

func (a *API) logs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	filter := logbuf.Filter{Minimum: logbuf.Level(r.URL.Query().Get("level")), DeliveryID: r.URL.Query().Get("delivery_id"), EndpointID: r.URL.Query().Get("endpoint_id"), Contains: r.URL.Query().Get("q")}
	items := a.dispatcher.Logs().Newest(filter, limitOf(r, 100, 500))
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items), "evicted": a.dispatcher.Logs().Evicted()})
}
