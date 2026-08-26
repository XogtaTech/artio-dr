package metrics

import (
	"encoding/json"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

const dashboardPath = "../../../artio-dr-deploy/grafana/artio-dr-overview.json"

// javaTierSeries are the dashboard's panels that this tier cannot fill. Audit
// is a JDBC writer the Go daemon does not have; catch-up strategies are the
// Spark engine's. They are listed rather than silently missing so that a new
// unexplained gap fails this test.
var javaTierSeries = map[string]string{
	"artio_dr_audit_db_healthy":                   "audit is a Java-tier JDBC writer",
	"artio_dr_audit_queue_depth":                  "audit is a Java-tier JDBC writer",
	"artio_dr_audit_last_flush_age_seconds":       "audit is a Java-tier JDBC writer",
	"artio_dr_audit_rows_dropped_total":           "audit is a Java-tier JDBC writer",
	"artio_dr_catchup_strategy_invocations_total": "catch-up strategies run in the Spark engine",
	// Defined as the age of the oldest event still waiting — the real RPO
	// exposure. HDFS edit batches carry transaction ids and no timestamps, so
	// this tier cannot compute it; artio_dr_hdfs_txid_backlog says how far
	// behind it is in the unit it actually has, and
	// artio_dr_metadata_lag_seconds gives a true lag for the plane whose
	// events do carry a time.
	"artio_dr_replication_lag_seconds": "needs event timestamps the HDFS edit stream does not carry",
	// The delay buffer is the Java engine's. Publishing a window this tier
	// does not apply — as zero, or as the Java value — would invite reading
	// lag against a floor that is not there.
	"artio_dr_delay_window_seconds":       "the Go daemon has no delay buffer",
	"artio_dr_delay_batch_window_seconds": "the Go daemon has no delay buffer",
}

// Every series the shipped dashboard queries is either exposed here or listed
// above with a reason. Without this the two drift: a panel gets added and
// nobody notices the Go tier leaves it blank.
func TestDashboardSeriesAreExposedOrExplained(t *testing.T) {
	raw, err := os.ReadFile(dashboardPath)
	if err != nil {
		t.Skipf("dashboard not readable from here: %v", err)
	}
	var dashboard struct {
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dashboard); err != nil {
		t.Fatalf("dashboard is not valid JSON: %v", err)
	}

	registry := NewRegistry()
	replication := NewReplication(registry, time.Now)
	// Config validation requires at least one sink, so a running daemon has
	// always declared one by the time it serves /metrics.
	replication.DeclareSink("dr")
	// The gauges main registers directly; named here because this package
	// cannot import package main.
	for _, name := range []string{
		"artio_dr_daemon_up_seconds", "artio_dr_daemon_leader",
		"artio_dr_daemon_phase", "artio_dr_watermark_hdfs_tx_id",
		"artio_dr_watermark_hms_event_id",
	} {
		registry.Gauge(name, "registered by main", func() float64 { return 0 })
	}
	// Registered by main only when a metadata sink is configured, reading the
	// sink's own counters.
	registry.Gauge("artio_dr_metadata_gate_seconds", "registered by main",
		func() float64 { return 0 })
	for _, name := range []string{
		"artio_dr_metadata_events_filtered_total",
		"artio_dr_metadata_events_replayed_total",
		"artio_dr_metadata_events_ignored_total",
	} {
		registry.CounterFunc(name, "registered by main", func() float64 { return 0 })
	}
	exposed := render(registry)

	seriesName := regexp.MustCompile(`artio_dr_[a-z_]+`)
	missing := map[string][]string{}
	for _, panel := range dashboard.Panels {
		for _, target := range panel.Targets {
			for _, name := range seriesName.FindAllString(target.Expr, -1) {
				// histogram_quantile queries name the _bucket child.
				base := strings.TrimSuffix(name, "_bucket")
				if strings.Contains(exposed, base) {
					continue
				}
				if _, known := javaTierSeries[base]; known {
					continue
				}
				missing[base] = append(missing[base], panel.Title)
			}
		}
	}
	if len(missing) > 0 {
		names := make([]string, 0, len(missing))
		for name := range missing {
			names = append(names, name+" ("+strings.Join(missing[name], ", ")+")")
		}
		sort.Strings(names)
		t.Fatalf("dashboard series neither exposed nor explained:\n  %s",
			strings.Join(names, "\n  "))
	}
}
