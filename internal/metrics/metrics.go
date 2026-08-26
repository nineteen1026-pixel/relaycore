package metrics

import (
	"errors"
	"sort"
	"sync"
)

type Histogram struct {
	Count uint64  `json:"count"`
	Sum   float64 `json:"sum"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
}

func (h Histogram) Mean() float64 {
	if h.Count == 0 {
		return 0
	}
	return h.Sum / float64(h.Count)
}

type Registry struct {
	mu         sync.RWMutex
	counters   map[string]int64
	histograms map[string]Histogram
}

func New() *Registry {
	return &Registry{counters: make(map[string]int64), histograms: make(map[string]Histogram)}
}

func (r *Registry) Add(name string, delta int64) error {
	if name == "" {
		return errors.New("metrics: empty counter name")
	}
	r.mu.Lock()
	r.counters[name] += delta
	r.mu.Unlock()
	return nil
}

func (r *Registry) Set(name string, value int64) error {
	if name == "" {
		return errors.New("metrics: empty counter name")
	}
	r.mu.Lock()
	r.counters[name] = value
	r.mu.Unlock()
	return nil
}

func (r *Registry) Observe(name string, value float64) error {
	if name == "" {
		return errors.New("metrics: empty histogram name")
	}
	r.mu.Lock()
	h := r.histograms[name]
	if h.Count == 0 || value < h.Min {
		h.Min = value
	}
	if h.Count == 0 || value > h.Max {
		h.Max = value
	}
	h.Count++
	h.Sum += value
	r.histograms[name] = h
	r.mu.Unlock()
	return nil
}

type Counter struct {
	Name  string `json:"name"`
	Value int64  `json:"value"`
}

type HistogramValue struct {
	Name string `json:"name"`
	Histogram
	Mean float64 `json:"mean"`
}

type Snapshot struct {
	Counters   []Counter        `json:"counters"`
	Histograms []HistogramValue `json:"histograms"`
}

func (r *Registry) Snapshot() Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := Snapshot{}
	for name, value := range r.counters {
		out.Counters = append(out.Counters, Counter{Name: name, Value: value})
	}
	for name, value := range r.histograms {
		out.Histograms = append(out.Histograms, HistogramValue{Name: name, Histogram: value, Mean: value.Mean()})
	}
	sort.Slice(out.Counters, func(i, j int) bool { return out.Counters[i].Name < out.Counters[j].Name })
	sort.Slice(out.Histograms, func(i, j int) bool { return out.Histograms[i].Name < out.Histograms[j].Name })
	return out
}
