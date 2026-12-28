// Package metrics is a small metrics registry that renders the Prometheus
// text exposition format (version 0.0.4). It supports counters, gauges,
// gauge functions and histograms, each with optional labels.
package metrics

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Registry holds collectors and renders them.
type Registry struct {
	mu    sync.Mutex
	names map[string]bool
	cols  []collector
}

type collector interface {
	name() string
	write(w io.Writer)
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{names: map[string]bool{}} }

func (r *Registry) register(c collector) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.names[c.name()] {
		panic("metrics: duplicate metric name " + c.name())
	}
	r.names[c.name()] = true
	r.cols = append(r.cols, c)
}

// WriteText renders every metric, sorted by name.
func (r *Registry) WriteText(w io.Writer) error {
	r.mu.Lock()
	cols := append([]collector(nil), r.cols...)
	r.mu.Unlock()
	sort.Slice(cols, func(i, j int) bool { return cols[i].name() < cols[j].name() })
	var sb strings.Builder
	for _, c := range cols {
		c.write(&sb)
	}
	_, err := io.WriteString(w, sb.String())
	return err
}

// Handler serves the registry over HTTP.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_ = r.WriteText(w)
	})
}

// ---- helpers ----

type atomicFloat struct{ bits atomic.Uint64 }

func (f *atomicFloat) load() float64   { return math.Float64frombits(f.bits.Load()) }
func (f *atomicFloat) store(v float64) { f.bits.Store(math.Float64bits(v)) }
func (f *atomicFloat) add(d float64) {
	for {
		old := f.bits.Load()
		if f.bits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+d)) {
			return
		}
	}
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return strings.ReplaceAll(v, `"`, `\"`)
}

func formatLabels(names, values []string, extra ...string) string {
	if len(names) == 0 && len(extra) == 0 {
		return ""
	}
	parts := make([]string, 0, len(names)+len(extra)/2)
	for i, n := range names {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, n, escapeLabel(values[i])))
	}
	for i := 0; i+1 < len(extra); i += 2 {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, extra[i], escapeLabel(extra[i+1])))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return fmt.Sprintf("%g", v)
}

// vec is the label-keyed child table shared by the vector types.
type vec[T any] struct {
	mu       sync.RWMutex
	labels   []string
	children map[string]*child[T]
	make     func() *T
}

type child[T any] struct {
	values []string
	m      *T
}

func newVec[T any](labels []string, mk func() *T) *vec[T] {
	return &vec[T]{labels: labels, children: map[string]*child[T]{}, make: mk}
}

func (v *vec[T]) with(values []string) *T {
	if len(values) != len(v.labels) {
		panic(fmt.Sprintf("metrics: expected %d label values, got %d", len(v.labels), len(values)))
	}
	key := strings.Join(values, "\xff")
	v.mu.RLock()
	c, ok := v.children[key]
	v.mu.RUnlock()
	if ok {
		return c.m
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if c, ok := v.children[key]; ok {
		return c.m
	}
	c = &child[T]{values: append([]string(nil), values...), m: v.make()}
	v.children[key] = c
	return c.m
}

func (v *vec[T]) each(f func(values []string, m *T)) {
	v.mu.RLock()
	keys := make([]string, 0, len(v.children))
	for k := range v.children {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	kids := make([]*child[T], len(keys))
	for i, k := range keys {
		kids[i] = v.children[k]
	}
	v.mu.RUnlock()
	for _, c := range kids {
		f(c.values, c.m)
	}
}

// ---- counter ----

// Counter only goes up.
type Counter struct{ v atomicFloat }

// Inc adds one.
func (c *Counter) Inc() { c.v.add(1) }

// Add adds d, which must not be negative.
func (c *Counter) Add(d float64) {
	if d < 0 {
		panic("metrics: counter cannot decrease")
	}
	c.v.add(d)
}

// Value returns the current count.
func (c *Counter) Value() float64 { return c.v.load() }

// CounterVec is a family of counters keyed by label values.
type CounterVec struct {
	n, help string
	v       *vec[Counter]
}

// NewCounterVec registers a labelled counter family.
func (r *Registry) NewCounterVec(name, help string, labels ...string) *CounterVec {
	cv := &CounterVec{n: name, help: help, v: newVec(labels, func() *Counter { return &Counter{} })}
	r.register(cv)
	return cv
}

// NewCounter registers an unlabelled counter.
func (r *Registry) NewCounter(name, help string) *Counter {
	return r.NewCounterVec(name, help).With()
}

// With returns the counter for the given label values.
func (cv *CounterVec) With(values ...string) *Counter { return cv.v.with(values) }

func (cv *CounterVec) name() string { return cv.n }
func (cv *CounterVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", cv.n, cv.help, cv.n)
	cv.v.each(func(values []string, c *Counter) {
		fmt.Fprintf(w, "%s%s %s\n", cv.n, formatLabels(cv.v.labels, values), formatFloat(c.Value()))
	})
}

// ---- gauge ----

// Gauge can go up and down.
type Gauge struct{ v atomicFloat }

// Set sets the value.
func (g *Gauge) Set(v float64) { g.v.store(v) }

// Add adds d (may be negative).
func (g *Gauge) Add(d float64) { g.v.add(d) }

// Inc adds one.
func (g *Gauge) Inc() { g.v.add(1) }

// Dec subtracts one.
func (g *Gauge) Dec() { g.v.add(-1) }

// Value returns the current value.
func (g *Gauge) Value() float64 { return g.v.load() }

// GaugeVec is a family of gauges.
type GaugeVec struct {
	n, help string
	v       *vec[Gauge]
}

// NewGaugeVec registers a labelled gauge family.
func (r *Registry) NewGaugeVec(name, help string, labels ...string) *GaugeVec {
	gv := &GaugeVec{n: name, help: help, v: newVec(labels, func() *Gauge { return &Gauge{} })}
	r.register(gv)
	return gv
}

// NewGauge registers an unlabelled gauge.
func (r *Registry) NewGauge(name, help string) *Gauge { return r.NewGaugeVec(name, help).With() }

// With returns the gauge for the given label values.
func (gv *GaugeVec) With(values ...string) *Gauge { return gv.v.with(values) }

func (gv *GaugeVec) name() string { return gv.n }
func (gv *GaugeVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", gv.n, gv.help, gv.n)
	gv.v.each(func(values []string, g *Gauge) {
		fmt.Fprintf(w, "%s%s %s\n", gv.n, formatLabels(gv.v.labels, values), formatFloat(g.Value()))
	})
}

// gaugeFunc samples a callback at scrape time.
type gaugeFunc struct {
	n, help string
	f       func() float64
}

// NewGaugeFunc registers a gauge whose value is read when metrics are rendered.
func (r *Registry) NewGaugeFunc(name, help string, f func() float64) {
	r.register(&gaugeFunc{n: name, help: help, f: f})
}

func (g *gaugeFunc) name() string { return g.n }
func (g *gaugeFunc) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n", g.n, g.help, g.n, g.n, formatFloat(g.f()))
}

// ---- histogram ----

// DefBuckets are latency buckets in seconds, from 0.5 ms to 10 s.
var DefBuckets = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

// Histogram counts observations into cumulative buckets.
type Histogram struct {
	bounds []float64
	counts []atomic.Uint64 // per bucket, non-cumulative; the last is +Inf
	sum    atomicFloat
	count  atomic.Uint64
}

func newHistogram(bounds []float64) *Histogram {
	return &Histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds)+1)}
}

// Observe records one value.
func (h *Histogram) Observe(v float64) {
	i := sort.SearchFloat64s(h.bounds, v) // first bound >= v
	h.counts[i].Add(1)
	h.sum.add(v)
	h.count.Add(1)
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 { return h.count.Load() }

// Sum returns the sum of observations.
func (h *Histogram) Sum() float64 { return h.sum.load() }

// HistogramVec is a family of histograms sharing bucket bounds.
type HistogramVec struct {
	n, help string
	bounds  []float64
	v       *vec[Histogram]
}

// NewHistogramVec registers a labelled histogram family. Bounds must be
// strictly increasing; nil selects DefBuckets.
func (r *Registry) NewHistogramVec(name, help string, bounds []float64, labels ...string) *HistogramVec {
	if bounds == nil {
		bounds = DefBuckets
	}
	for i := 1; i < len(bounds); i++ {
		if bounds[i] <= bounds[i-1] {
			panic("metrics: histogram bounds must be strictly increasing")
		}
	}
	hv := &HistogramVec{n: name, help: help, bounds: bounds}
	hv.v = newVec(labels, func() *Histogram { return newHistogram(bounds) })
	r.register(hv)
	return hv
}

// With returns the histogram for the given label values.
func (hv *HistogramVec) With(values ...string) *Histogram { return hv.v.with(values) }

func (hv *HistogramVec) name() string { return hv.n }
func (hv *HistogramVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", hv.n, hv.help, hv.n)
	hv.v.each(func(values []string, h *Histogram) {
		var cum uint64
		for i, b := range h.bounds {
			cum += h.counts[i].Load()
			fmt.Fprintf(w, "%s_bucket%s %d\n", hv.n, formatLabels(hv.v.labels, values, "le", formatFloat(b)), cum)
		}
		cum += h.counts[len(h.bounds)].Load()
		fmt.Fprintf(w, "%s_bucket%s %d\n", hv.n, formatLabels(hv.v.labels, values, "le", "+Inf"), cum)
		fmt.Fprintf(w, "%s_sum%s %s\n", hv.n, formatLabels(hv.v.labels, values), formatFloat(h.Sum()))
		fmt.Fprintf(w, "%s_count%s %d\n", hv.n, formatLabels(hv.v.labels, values), h.Count())
	})
}
