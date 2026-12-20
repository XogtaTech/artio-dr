package metrics

import (
	"sync"
	"time"
)

// Replication implements the replication package's Observer and publishes what
// the shipped Grafana dashboard queries.
//
// The series the Go tier cannot state as fact are absent, not zero: the audit
// gauges and the catch-up counter belong to the Java tier, and a zero there
// would read as "healthy and idle" rather than "not this tier's job".
type Replication struct {
	batches       func(status string) *Counter
	operations    func(status string) *Counter
	bytes         func(sink string) *Counter
	batchDuration *Histogram
	replayFailure *Counter
	refused       func(sink string) *Counter

	mu             sync.Mutex
	caughtUpAt     time.Time
	metadataSeenAt time.Time
	behind         int64
	now            func() time.Time

	registry *Registry
}

// NewReplication registers the replication series on r.
//
// artio_dr_replication_lag_seconds appears only when a delay buffer is
// configured, through TrackDelayBuffer. The Java tier defines it as the age of
// the oldest event still waiting, and without a buffer holding operations
// there is nothing to take that age from — HDFS edit batches carry transaction
// ids, not timestamps. Publishing poll timing under that name would read
// healthy while the daemon sat hours behind, since every poll pass completes
// whether it is applying the newest transaction or chewing through a backlog.
//
// The data plane's distance from the primary is published as Hadoop's own
// estimate instead. Its absolute value is not a count of unreplicated work:
// the edit log records transactions that never become inotify events, so on
// this harness it sat around 2000 while the DR side was byte-for-byte level
// with the primary. Hadoop says as much — "really only useful when compared to
// previous or subsequent returned values" — so the signal is the slope, and
// the help text says so where an operator will read it.
func NewReplication(r *Registry, now func() time.Time) *Replication {
	if now == nil {
		now = time.Now
	}
	replication := &Replication{now: now, caughtUpAt: now(), registry: r}

	replication.batches = func(status string) *Counter {
		return r.Counter("artio_dr_batches_total",
			"Event batches applied, by outcome.", map[string]string{"status": status})
	}
	replication.operations = func(status string) *Counter {
		return r.Counter("artio_dr_copy_tasks_total",
			"Replication operations applied, by outcome.", map[string]string{"status": status})
	}
	replication.bytes = func(sink string) *Counter {
		return r.Counter("artio_dr_bytes_transferred_total",
			"Payload bytes committed to a sink.", map[string]string{"sink": sink})
	}
	replication.refused = func(sink string) *Counter {
		return r.Counter("artio_dr_copy_refused_plaintext_total",
			"Files refused because they are in an HDFS encryption zone on the primary "+
				"and their DR path is in none, so the copy would be plaintext. Each "+
				"refusal fails that file's operation; the batch retries until the DR "+
				"zone exists or the sink sets allowPlaintextCopy.",
			map[string]string{"sink": sink})
	}
	// Pre-created at zero for every status the daemon can report. A counter
	// that springs into existence on first use leaves rate() with nothing to
	// read, so the dashboard shows "No data" on a healthy but quiet daemon —
	// indistinguishable, to anyone looking, from a daemon that is not running.
	for _, status := range []string{"OK", "FAILED"} {
		replication.batches(status)
		replication.operations(status)
	}

	replication.batchDuration = r.Histogram("artio_dr_batch_duration_seconds",
		"Wall time to apply one event batch.", DefaultDurationBuckets)
	replication.replayFailure = r.Counter("artio_dr_metadata_replay_failures_total",
		"Metastore events that could not be replayed.", nil)

	r.Gauge("artio_dr_poll_age_seconds",
		"Seconds since the last poll pass completed. Poller liveness, NOT lag: "+
			"a pass working through a backlog resets this too.",
		replication.pollAgeSeconds)
	r.Gauge("artio_dr_hdfs_txids_behind_estimate",
		"Hadoop's getTxidsBehindEstimate: NameNode syncTxid minus the last txid "+
			"read, or -1 when unavailable. TREND ONLY — the absolute value counts "+
			"edit-log transactions that never become events, so it is nonzero on a "+
			"fully caught-up cluster. A steadily rising value means events are "+
			"being produced faster than they are read; alert on the slope.",
		replication.txidsBehind)
	r.Gauge("artio_dr_metadata_lag_seconds",
		"Age of the oldest metastore event still waiting, 0 when level with the "+
			"metastore. Metastore notifications carry the time the primary "+
			"recorded them, so this is a true lag and not a poll interval. It "+
			"does not drift upward on a quiet cluster.",
		replication.metadataLagSeconds)
	return replication
}

func (m *Replication) BatchApplied(status string, duration time.Duration) {
	m.batches(status).Inc()
	m.batchDuration.Observe(duration.Seconds())
}

// OperationApplied counts by outcome. The kind is deliberately not a label:
// the dashboard selects on status alone, and a label per operation kind
// multiplies the series count for no query anyone runs.
func (m *Replication) OperationApplied(_, status string) { m.operations(status).Inc() }

func (m *Replication) BytesTransferred(sink string, count int64) {
	if count <= 0 {
		return
	}
	if sink == "" {
		sink = "default"
	}
	m.bytes(sink).Add(float64(count))
}

func (m *Replication) CaughtUp(at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if at.After(m.caughtUpAt) {
		m.caughtUpAt = at
	}
}

// DeclareSink publishes a sink's byte counter at zero before it has moved
// anything, for the same reason the status counters are pre-created.
func (m *Replication) DeclareSink(name string) {
	if name == "" {
		name = "default"
	}
	m.bytes(name)
}

// DeclareHDFSSink also publishes the sink's plaintext-refusal counter at zero,
// so an alert on it has a series to evaluate before the first refusal.
func (m *Replication) DeclareHDFSSink(name string) {
	m.DeclareSink(name)
	m.refused(sinkLabel(name))
}

// PlaintextCopyRefused counts one file the encryption-zone guard refused.
func (m *Replication) PlaintextCopyRefused(sink string) { m.refused(sinkLabel(sink)).Inc() }

func sinkLabel(name string) string {
	if name == "" {
		return "default"
	}
	return name
}

// MetadataReplayFailed counts one metastore event that could not be replayed.
func (m *Replication) MetadataReplayFailed() { m.replayFailure.Inc() }

func (m *Replication) pollAgeSeconds() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	seconds := m.now().Sub(m.caughtUpAt).Seconds()
	if seconds < 0 {
		return 0
	}
	return seconds
}

// TrackDelayBuffer publishes the configured window and the true replication
// lag it makes measurable.
//
// With a buffer in front of the sinks this tier can finally answer the
// question the Java tier answers: the age of the oldest operation that has not
// reached the target. Without one there was nothing holding operations to
// measure, which is why the series was absent.
func (m *Replication) TrackDelayBuffer(window time.Duration, oldestPending func() time.Duration) {
	m.registry.Gauge("artio_dr_delay_window_seconds",
		"Configured delayWindowMs: how long each operation is held before it may "+
			"be applied. This is the floor under replication lag — lag below it "+
			"means the measurement is wrong, not that replication is fast.",
		func() float64 { return window.Seconds() })
	m.registry.Gauge("artio_dr_replication_lag_seconds",
		"Age of the oldest operation still waiting to reach the target, 0 when "+
			"level with the primary. The real RPO exposure: what would be lost if "+
			"the primary went now.",
		func() float64 { return oldestPending().Seconds() })
}

// TxidsBehind records Hadoop's estimate for the next scrape.
func (m *Replication) TxidsBehind(estimate int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.behind = estimate
}

func (m *Replication) txidsBehind() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return float64(m.behind)
}

// MetadataPollResult records what one poll pass found waiting.
func (m *Replication) MetadataPollResult(oldestPending time.Time, pending int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pending == 0 {
		// Nothing waiting is nothing behind, whatever the clock says about the
		// last event applied.
		m.metadataSeenAt = time.Time{}
		return
	}
	m.metadataSeenAt = oldestPending
}

func (m *Replication) metadataLagSeconds() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.metadataSeenAt.IsZero() {
		return 0
	}
	seconds := m.now().Sub(m.metadataSeenAt).Seconds()
	if seconds < 0 {
		return 0
	}
	return seconds
}

// MetadataLagSeconds is artio_dr_metadata_lag_seconds as a value, for the
// recovery-readiness report's stream section.
func (m *Replication) MetadataLagSeconds() float64 { return m.metadataLagSeconds() }
