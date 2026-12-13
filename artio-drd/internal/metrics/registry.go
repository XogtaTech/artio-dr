// Package metrics exposes the daemon's state in Prometheus text format.
//
// The exposition format is a few lines of text, so it is written directly
// rather than vendoring a client library — the same trade the rest of this
// daemon makes. Metric NAMES deliberately match the Java engine's, so the
// dashboard and alert rules in artio-dr-deploy/ work unchanged whichever tier
// is running. A metric that cannot be computed honestly is omitted rather than
// approximated: an inaccurate lag gauge is worse than none, having already
// paged an on-call against a healthy cluster.
package metrics

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type kind string

const (
	kindGauge   kind = "gauge"
	kindCounter kind = "counter"
)

type series struct {
	name   string
	help   string
	kind   kind
	labels map[string]string
	value  func() float64
}

// Registry holds the daemon's metrics. Gauges read through a closure so the
// value is sampled at scrape time rather than pushed on a timer.
type Registry struct {
	mu             sync.RWMutex
	entries        []*series
	counters       map[string]*Counter
	histograms     map[string]*Histogram
	histogramOrder []histogramEntry
}

func NewRegistry() *Registry {
	return &Registry{
		counters:   map[string]*Counter{},
		histograms: map[string]*Histogram{},
	}
}

// Gauge registers a value sampled at scrape time.
func (r *Registry) Gauge(name, help string, read func() float64) {
	r.register(&series{name: name, help: help, kind: kindGauge, value: read})
}

// CounterFunc registers a monotonic total that is read at scrape time rather
// than incremented here, for counts something else already keeps.
//
// It exists so a "_total" is typed as a counter: rate() and increase() assume
// counter semantics, and a gauge that only ever rises still reads as a gauge
// to anyone writing a query against it.
func (r *Registry) CounterFunc(name, help string, read func() float64) {
	r.register(&series{name: name, help: help, kind: kindCounter, value: read})
}

// LabelledCounterFunc is CounterFunc with a fixed label set.
func (r *Registry) LabelledCounterFunc(name, help string, labels map[string]string, read func() float64) {
	r.register(&series{name: name, help: help, kind: kindCounter, labels: labels, value: read})
}

// LabelledGauge registers a gauge carrying a fixed label set.
func (r *Registry) LabelledGauge(name, help string, labels map[string]string, read func() float64) {
	r.register(&series{name: name, help: help, kind: kindGauge, labels: labels, value: read})
}

// Counter returns a monotonic counter, creating it on first use. Repeated calls
// with the same name and labels return the same counter.
func (r *Registry) Counter(name, help string, labels map[string]string) *Counter {
	key := name + "|" + labelKey(labels)

	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.counters[key]; ok {
		return existing
	}
	counter := &Counter{}
	r.counters[key] = counter
	r.entries = append(r.entries, &series{
		name:   name,
		help:   help,
		kind:   kindCounter,
		labels: labels,
		value:  counter.Value,
	})
	return counter
}

func (r *Registry) register(s *series) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, s)
}

// Counter is a monotonic float counter safe for concurrent use.
type Counter struct {
	mu sync.Mutex
	v  float64
}

func (c *Counter) Inc()          { c.Add(1) }
func (c *Counter) Add(n float64) { c.mu.Lock(); c.v += n; c.mu.Unlock() }

func (c *Counter) Value() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.v
}

// Write renders the exposition format. HELP and TYPE are emitted once per
// metric name even when several label sets share it, which is what the format
// requires.
func (r *Registry) Write(w *strings.Builder) {
	r.mu.RLock()
	entries := make([]*series, len(r.entries))
	copy(entries, r.entries)
	r.mu.RUnlock()

	sort.SliceStable(entries, func(i, j int) bool { return entries[i].name < entries[j].name })

	lastName := ""
	for _, s := range entries {
		if s.name != lastName {
			fmt.Fprintf(w, "# HELP %s %s\n", s.name, s.help)
			fmt.Fprintf(w, "# TYPE %s %s\n", s.name, s.kind)
			lastName = s.name
		}
		w.WriteString(s.name)
		w.WriteString(renderLabels(s.labels))
		w.WriteByte(' ')
		w.WriteString(strconv.FormatFloat(s.value(), 'g', -1, 64))
		w.WriteByte('\n')
	}

	r.mu.RLock()
	histograms := make([]histogramEntry, len(r.histogramOrder))
	copy(histograms, r.histogramOrder)
	r.mu.RUnlock()
	sort.SliceStable(histograms, func(i, j int) bool { return histograms[i].name < histograms[j].name })
	for _, entry := range histograms {
		fmt.Fprintf(w, "# HELP %s %s\n", entry.name, entry.help)
		fmt.Fprintf(w, "# TYPE %s histogram\n", entry.name)
		entry.histogram.write(w, entry.name)
	}
}

func labelKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(labels[name])
		b.WriteByte(',')
	}
	return b.String()
}

func renderLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(name)
		b.WriteString(`="`)
		b.WriteString(escapeLabel(labels[name]))
		b.WriteString(`"`)
	}
	b.WriteByte('}')
	return b.String()
}

func escapeLabel(v string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return replacer.Replace(v)
}
