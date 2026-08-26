package metrics

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Histogram is a cumulative histogram in Prometheus exposition form: one
// _bucket series per upper bound plus _sum and _count.
//
// histogram_quantile, which the shipped dashboard uses for batch duration,
// reads the _bucket series and requires a +Inf bucket, so one is always
// emitted whatever bounds are configured.
type Histogram struct {
	mu     sync.Mutex
	bounds []float64
	counts []uint64 // one per bound, plus a trailing +Inf
	sum    float64
	total  uint64
}

// DefaultDurationBuckets spans a batch that completes in milliseconds to one
// that takes several minutes, which is the range these have been seen across.
var DefaultDurationBuckets = []float64{
	0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300,
}

// Histogram registers a histogram, creating it on first use.
func (r *Registry) Histogram(name, help string, bounds []float64) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.histograms[name]; ok {
		return existing
	}
	sorted := append([]float64(nil), bounds...)
	sort.Float64s(sorted)
	histogram := &Histogram{bounds: sorted, counts: make([]uint64, len(sorted)+1)}
	r.histograms[name] = histogram
	r.histogramOrder = append(r.histogramOrder, histogramEntry{
		name: name, help: help, histogram: histogram,
	})
	return histogram
}

// Observe records one value.
func (h *Histogram) Observe(value float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sum += value
	h.total++
	// Cumulative: a value falls in its own bucket and every wider one, which
	// is what the exposition format means by le.
	for i, bound := range h.bounds {
		if value <= bound {
			h.counts[i]++
		}
	}
	h.counts[len(h.bounds)]++
}

type histogramEntry struct {
	name      string
	help      string
	histogram *Histogram
}

func (h *Histogram) write(w *strings.Builder, name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, bound := range h.bounds {
		fmt.Fprintf(w, "%s_bucket{le=\"%s\"} %d\n",
			name, strconv.FormatFloat(bound, 'g', -1, 64), h.counts[i])
	}
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", name, h.counts[len(h.bounds)])
	fmt.Fprintf(w, "%s_sum %s\n", name, strconv.FormatFloat(h.sum, 'g', -1, 64))
	fmt.Fprintf(w, "%s_count %d\n", name, h.total)
}
