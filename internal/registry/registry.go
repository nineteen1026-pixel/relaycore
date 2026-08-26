package registry

import (
	"context"
	"errors"
	"sort"
	"sync"

	"relaycore/internal/model"
)

var (
	ErrDuplicate = errors.New("registry: duplicate endpoint")
	ErrNotFound  = errors.New("registry: endpoint not found")
)

type Registry struct {
	mu        sync.RWMutex
	endpoints map[string]model.Endpoint
}

func New() *Registry { return &Registry{endpoints: make(map[string]model.Endpoint)} }

func (r *Registry) Add(endpoint model.Endpoint) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.endpoints[endpoint.ID]; exists {
		return ErrDuplicate
	}
	r.endpoints[endpoint.ID] = endpoint.Clone()
	return nil
}

func (r *Registry) Replace(endpoint model.Endpoint) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.endpoints[endpoint.ID]; !exists {
		return ErrNotFound
	}
	r.endpoints[endpoint.ID] = endpoint.Clone()
	return nil
}

func (r *Registry) Upsert(endpoint model.Endpoint) bool {
	r.mu.Lock()
	_, replaced := r.endpoints[endpoint.ID]
	r.endpoints[endpoint.ID] = endpoint.Clone()
	r.mu.Unlock()
	return replaced
}

func (r *Registry) Remove(id string) bool {
	r.mu.Lock()
	_, exists := r.endpoints[id]
	delete(r.endpoints, id)
	r.mu.Unlock()
	return exists
}

func (r *Registry) Get(id string) (model.Endpoint, bool) {
	r.mu.RLock()
	endpoint, ok := r.endpoints[id]
	r.mu.RUnlock()
	return endpoint.Clone(), ok
}

func (r *Registry) List() []model.Endpoint {
	r.mu.RLock()
	out := make([]model.Endpoint, 0, len(r.endpoints))
	for _, endpoint := range r.endpoints {
		out = append(out, endpoint.Clone())
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (r *Registry) Watch(ctx context.Context, events <-chan struct{}) <-chan []model.Endpoint {
	out := make(chan []model.Endpoint, 1)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-events:
				if !ok {
					return
				}
				latest := r.List()
				select {
				case out <- latest:
				default:
					select {
					case <-out:
					default:
					}
					select {
					case out <- latest:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()
	return out
}
