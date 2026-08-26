package metrics

import (
	"strings"
	"testing"
	"time"
)

func render(r *Registry) string {
	var b strings.Builder
	r.Write(&b)
	return b.String()
}

// histogram_quantile, which the batch-duration panel uses, reads the _bucket
// series and needs a +Inf bucket alongside _sum and _count.
func TestHistogramRendersBucketsSumAndCount(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("artio_dr_batch_duration_seconds", "help", []float64{0.1, 1})
	h.Observe(0.05)
	h.Observe(0.5)
	h.Observe(30)

	out := render(r)
	for _, want := range []string{
		`artio_dr_batch_duration_seconds_bucket{le="0.1"} 1`,
		`artio_dr_batch_duration_seconds_bucket{le="1"} 2`,
		`artio_dr_batch_duration_seconds_bucket{le="+Inf"} 3`,
		"artio_dr_batch_duration_seconds_count 3",
		"# TYPE artio_dr_batch_duration_seconds histogram",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

// Poll age is liveness, and is named so. It resets on any completed pass,
// including one that merely applied a chunk of a large backlog, which is
// exactly why it must not be published as replication lag.
func TestPollAgeTracksCompletedPasses(t *testing.T) {
	clock := time.Unix(1000, 0)
	r := NewRegistry()
	m := NewReplication(r, func() time.Time { return clock })

	m.CaughtUp(clock)
	clock = clock.Add(90 * time.Second)
	if !strings.Contains(render(r), "artio_dr_poll_age_seconds 90") {
		t.Fatalf("poll age should track time since the last pass:\n%s", render(r))
	}

	// An idle pass that finds nothing still counts as a completed pass.
	m.CaughtUp(clock)
	if !strings.Contains(render(r), "artio_dr_poll_age_seconds 0") {
		t.Fatalf("an idle pass should reset poll age:\n%s", render(r))
	}
}

// The name replication_lag_seconds means the age of the oldest event still
// waiting. This tier cannot compute that — HDFS edit batches carry no
// timestamps — and publishing poll timing under it would read healthy while
// the daemon sat hours behind.
func TestReplicationLagSecondsIsNotPublishedHere(t *testing.T) {
	r := NewRegistry()
	NewReplication(r, time.Now)
	if strings.Contains(render(r), "artio_dr_replication_lag_seconds") {
		t.Fatal("a lag this tier cannot compute was published anyway")
	}
}

// Hadoop's estimate is published verbatim, including -1 for "unavailable",
// because reinterpreting it here would hide the one case its own javadoc says
// to ignore.
func TestTxidsBehindIsPublishedVerbatim(t *testing.T) {
	r := NewRegistry()
	m := NewReplication(r, time.Now)
	m.TxidsBehind(2001)
	if !strings.Contains(render(r), "artio_dr_hdfs_txids_behind_estimate 2001") {
		t.Fatalf("the estimate was not published:\n%s", render(r))
	}
	m.TxidsBehind(-1)
	if !strings.Contains(render(r), "artio_dr_hdfs_txids_behind_estimate -1") {
		t.Fatalf("unavailable should surface as -1:\n%s", render(r))
	}
}

// The help text has to warn that the level means nothing, because a nonzero
// reading on a caught-up cluster is the normal case and would otherwise look
// like permanent lag.
func TestTxidsBehindHelpWarnsAgainstReadingTheLevel(t *testing.T) {
	r := NewRegistry()
	NewReplication(r, time.Now)
	help := ""
	for _, line := range strings.Split(render(r), "\n") {
		if strings.HasPrefix(line, "# HELP artio_dr_hdfs_txids_behind_estimate") {
			help = line
		}
	}
	if !strings.Contains(help, "TREND ONLY") {
		t.Fatalf("help does not warn against reading the level: %q", help)
	}
}

// The lag is the age of the oldest event still WAITING, not of the last one
// applied. Measured from what was last applied it would keep climbing on a
// quiet cluster with nothing left to do — the same drift the Java tier warns
// about for watermark age — and would page while DR was perfectly current.
func TestMetadataLagMeasuresTheOldestPendingEvent(t *testing.T) {
	clock := time.Unix(10_000, 0)
	r := NewRegistry()
	m := NewReplication(r, func() time.Time { return clock })

	if !strings.Contains(render(r), "artio_dr_metadata_lag_seconds 0") {
		t.Fatalf("nothing polled yet should read 0:\n%s", render(r))
	}

	// Two waiting, the older recorded 45s ago.
	m.MetadataPollResult(clock.Add(-45*time.Second), 2)
	if !strings.Contains(render(r), "artio_dr_metadata_lag_seconds 45") {
		t.Fatalf("lag should be the oldest pending event's age:\n%s", render(r))
	}

	// The pass drains them; the next finds nothing.
	m.MetadataPollResult(time.Time{}, 0)
	if !strings.Contains(render(r), "artio_dr_metadata_lag_seconds 0") {
		t.Fatalf("caught up should read 0:\n%s", render(r))
	}

	// And it stays 0 as the clock runs on, rather than drifting upward.
	clock = clock.Add(2 * time.Hour)
	if !strings.Contains(render(r), "artio_dr_metadata_lag_seconds 0") {
		t.Fatalf("an idle cluster drifted upward:\n%s", render(r))
	}
}

// The dashboard selects copy_tasks_total on status and batches_total on
// status, and bytes_transferred_total per sink. Those labels are the contract.
func TestReplicationSeriesCarryTheLabelsTheDashboardSelectsOn(t *testing.T) {
	r := NewRegistry()
	m := NewReplication(r, time.Now)

	m.BatchApplied("OK", 250*time.Millisecond)
	m.BatchApplied("FAILED", time.Second)
	m.OperationApplied("COPY", "OK")
	m.OperationApplied("COPY", "FAILED")
	m.BytesTransferred("dr-cluster", 4096)
	m.MetadataReplayFailed()

	out := render(r)
	for _, want := range []string{
		`artio_dr_batches_total{status="OK"} 1`,
		`artio_dr_batches_total{status="FAILED"} 1`,
		`artio_dr_copy_tasks_total{status="OK"} 1`,
		`artio_dr_copy_tasks_total{status="FAILED"} 1`,
		`artio_dr_bytes_transferred_total{sink="dr-cluster"} 4096`,
		"artio_dr_metadata_replay_failures_total 1",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

// Zero-byte operations are real (MKDIR, DELETE) and must not create a series
// that reads as a sink transferring nothing.
func TestZeroBytesDoesNotCreateASeries(t *testing.T) {
	r := NewRegistry()
	NewReplication(r, time.Now).BytesTransferred("dr", 0)
	if strings.Contains(render(r), "artio_dr_bytes_transferred_total") {
		t.Fatal("a zero-byte report created a bytes series")
	}
}

// The audit and catch-up series belong to the Java tier. Publishing them as
// zero here would read as healthy and idle rather than as not-this-tier.
func TestJavaOnlySeriesAreAbsentNotZero(t *testing.T) {
	r := NewRegistry()
	NewReplication(r, time.Now)
	out := render(r)
	for _, absent := range []string{
		"artio_dr_audit_db_healthy",
		"artio_dr_audit_queue_depth",
		"artio_dr_audit_rows_dropped_total",
		"artio_dr_audit_last_flush_age_seconds",
		"artio_dr_catchup_strategy_invocations_total",
	} {
		if strings.Contains(out, absent) {
			t.Fatalf("%s is the Java tier's and must not be published here", absent)
		}
	}
}

// The lag series appears only with a buffer behind it, and reports what the
// buffer is holding rather than poll timing.
func TestReplicationLagAppearsWithADelayBuffer(t *testing.T) {
	r := NewRegistry()
	m := NewReplication(r, time.Now)
	if strings.Contains(render(r), "artio_dr_replication_lag_seconds") {
		t.Fatal("lag was published without a buffer to measure")
	}

	oldest := 42 * time.Second
	m.TrackDelayBuffer(5*time.Minute, func() time.Duration { return oldest })
	out := render(r)
	if !strings.Contains(out, "artio_dr_delay_window_seconds 300") {
		t.Fatalf("configured window missing:\n%s", out)
	}
	if !strings.Contains(out, "artio_dr_replication_lag_seconds 42") {
		t.Fatalf("lag should come from the buffer:\n%s", out)
	}

	oldest = 0
	if !strings.Contains(render(r), "artio_dr_replication_lag_seconds 0") {
		t.Fatalf("a drained buffer is not behind:\n%s", render(r))
	}
}
