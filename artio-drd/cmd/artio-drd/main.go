package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	"github.com/xogtatech/artio-dr/artio-drd/internal/acid"
	"github.com/xogtatech/artio-dr/artio-drd/internal/admin"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonruntime"
	"github.com/xogtatech/artio-dr/artio-drd/internal/governance"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsthrift"
	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/artio-drd/internal/metrics"
	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
	"github.com/xogtatech/artio-dr/artio-drd/internal/readiness"
	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

type repeatedStrings []string

func (values *repeatedStrings) String() string { return fmt.Sprint([]string(*values)) }
func (values *repeatedStrings) Set(value string) error {
	*values = append(*values, value)
	return nil
}

func main() {
	if len(os.Args) == 1 {
		printUsage()
		os.Exit(2)
	}
	// Before anything reaches the network: a malformed HTTPS_PROXY is
	// refused, naming the variable, and a proxy in use is said once.
	if _, err := proxyenv.Startup(os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "artio-drd:", err)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "iceberg":
		os.Exit(runIceberg(os.Args[2:]))
	case "verify":
		os.Exit(runVerify(os.Args[2:]))
	case "readiness":
		os.Exit(runReadiness(os.Args[2:]))
	case "verify-journal":
		os.Exit(runVerifyJournal(os.Args[2:], os.Stdout, os.Stderr))
	case "run":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		os.Exit(runDaemon(ctx, os.Args[2:]))
	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "usage: artio-drd <run|iceberg|verify|verify-journal|readiness> [options]")
	fmt.Fprintln(os.Stderr, "  secrets are read from NAME_FILE; -allow-env-secrets (or "+
		secretenv.AllowEnvVar+"=1) also accepts them from the plain environment variable")
}

type daemonSnapshots struct {
	state     *zkstate.Client
	phase     *atomic.Value
	acid      *acid.Guard
	readiness *readiness.Service
}

// Readiness serves /admin/readiness.
func (snapshots daemonSnapshots) Readiness() (any, bool, error) {
	report, err := snapshots.readiness.Report()
	if err != nil {
		return nil, false, err
	}
	return report, report.Ready, nil
}

func (snapshots daemonSnapshots) Health() admin.Health {
	phase := "STARTING"
	if snapshots.phase != nil {
		if current, ok := snapshots.phase.Load().(string); ok {
			phase = current
		}
	}
	return admin.Health{
		HARole:             snapshots.state.Role(),
		Phase:              phase,
		ZKConnected:        snapshots.state.Connected(),
		ACIDExcludedTables: snapshots.acid.Tables(),
	}
}

func (snapshots daemonSnapshots) Watermarks() (admin.Watermarks, error) {
	watermarks, err := snapshots.state.ReadWatermarks()
	if err != nil {
		return admin.Watermarks{}, err
	}
	return admin.Watermarks{
		LastHDFSTxID:   watermarks.LastHDFSTxID,
		LastHMSEventID: watermarks.LastHMSEventID,
		UpdatedAt:      watermarks.UpdatedAt,
	}, nil
}

func runDaemon(ctx context.Context, args []string) int {
	args, err := secretenv.Flags(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "artio-drd:", err)
		return 2
	}
	if args, err = linkpolicy.Flags(args); err != nil {
		fmt.Fprintln(os.Stderr, "artio-drd:", err)
		return 2
	}
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: artio-drd run <config.yaml> [-allow-env-secrets] [--allow-loopback-http]")
		return 2
	}
	config, err := daemonconfig.Load(args[0])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	dr := config.Artio.DR
	state, err := zkstate.Connect(
		ctx,
		dr.ZK.Connect,
		dr.ZK.Namespace,
		dr.ZK.SessionTimeout,
		dr.ZK.ConnectionTimeout,
		dr.ZK.DigestAuth,
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer state.Close()
	if state.Insecure() {
		// Said once, at startup, rather than left to whoever reads the ACLs
		// later: the watermark this daemon keeps in ZooKeeper is the record of
		// what has been replicated, and unauthenticated it is writable by
		// anything that can reach the ensemble.
		fmt.Fprintln(os.Stderr,
			"artio-drd: ZooKeeper session is unauthenticated — replication state is "+
				"world-writable; set artio.dr.zk.digestAuth to user:password")
	}
	// Built before the pipeline so the sinks, handler and poller report into
	// it. Names match the Java engine's, so the shipped dashboard and alert
	// rules work against whichever tier is running.
	registry := metrics.NewRegistry()
	replicationMetrics := metrics.NewReplication(registry, time.Now)

	resources, err := daemonruntime.BuildHDFS(dr, replicationMetrics)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer resources.Close()
	for _, sinkConfig := range dr.Sinks {
		if sinkConfig.Copy.IsObjectStore() {
			replicationMetrics.DeclareSink(sinkConfig.Name)
		} else {
			replicationMetrics.DeclareHDFSSink(sinkConfig.Name)
		}
	}
	filter, err := replication.NewPathFilter(dr.Filter.IncludeGlobs, dr.Filter.ExcludeGlobs)
	if err != nil {
		fmt.Fprintln(os.Stderr, "compile path filter:", err)
		return 2
	}
	var phase atomic.Value
	phase.Store("STARTING")

	// One route per sink, positional. A sink without a filter of its own takes
	// everything the cluster-wide filter admits, which is how every
	// deployment behaved before routing existed.
	routes := make([]*replication.PathFilter, 0, len(dr.Sinks))
	for _, sinkConfig := range dr.Sinks {
		if !sinkConfig.HasFilter() {
			routes = append(routes, nil)
			continue
		}
		route, err := replication.NewPathFilter(
			sinkConfig.Filter.IncludeGlobs, sinkConfig.Filter.ExcludeGlobs)
		if err != nil {
			fmt.Fprintf(os.Stderr, "compile filter for sink %s: %v\n", sinkConfig.Name, err)
			return 2
		}
		routes = append(routes, route)
	}
	// One guard for both streams: a table the metadata stream finds to be
	// transactional stops being copied on the data plane too.
	acidGuard := &acid.Guard{}
	registry.Gauge("artio_dr_acid_tables_excluded",
		"Hive ACID (transactional) tables excluded from replication, as recorded "+
			"from metastore events. Neither their metadata nor their files replicate.",
		func() float64 { return float64(len(acidGuard.Tables())) })
	registry.LabelledCounterFunc("artio_dr_acid_skipped_total",
		"Metastore events and file operations withheld because they belong to a "+
			"Hive ACID table.", map[string]string{"stream": "metadata"},
		func() float64 { return float64(acidGuard.MetadataEventsSkipped()) })
	registry.LabelledCounterFunc("artio_dr_acid_skipped_total",
		"Metastore events and file operations withheld because they belong to a "+
			"Hive ACID table.", map[string]string{"stream": "files"},
		func() float64 { return float64(acidGuard.FilesSkipped()) })

	handler := replication.OperationHandler{
		Filter:      filter,
		Sink:        replication.FanoutSink{Sinks: resources.Sinks, Routes: routes},
		Concurrency: dr.EventSource.CopyWorkers,
		Stat:        resources.Source.Stat,
		Observer:    replicationMetrics,
		ACID:        acidGuard,
	}
	var lastHDFSPoll int64
	// The window is the whole reason a `._COPYING_` staging file does not
	// cross the link: it is superseded by its own rename before it matures.
	var delayBuffer *replication.DelayBuffer
	if dr.EventSource.DelayWindow > 0 {
		delayBuffer = &replication.DelayBuffer{Window: dr.EventSource.DelayWindow}
		replicationMetrics.TrackDelayBuffer(dr.EventSource.DelayWindow, delayBuffer.OldestPendingAge)
	}
	poller := replication.Poller{
		Source:       resources.Source,
		State:        state,
		Handler:      handler,
		PollInterval: dr.EventSource.PollInterval,
		Observer:     replicationMetrics,
		Buffer:       delayBuffer,
	}
	// Phase reflects BOTH streams. HDFS_LIVE means data is replicating while
	// metadata is not, which is exactly the state to advertise when no HMS sink
	// is configured — assurance treats it as not-yet-complete rather than
	// letting a half-replicated catalog look finished.
	var hdfsReady, hmsReady atomic.Bool
	hmsConfigured := metadataSinkConfigured(dr)
	refreshPhase := func() {
		switch {
		case hdfsReady.Load() && (hmsReady.Load() || !hmsConfigured):
			if hmsConfigured {
				phase.Store("LIVE")
			} else {
				phase.Store("HDFS_LIVE")
			}
		case hdfsReady.Load():
			phase.Store("HDFS_LIVE")
		}
	}
	poller.Ready = func() { hdfsReady.Store(true); refreshPhase() }
	poller.OnPoll = func() { atomic.StoreInt64(&lastHDFSPoll, time.Now().UnixNano()) }

	pollerErrors := make(chan error, 1)
	go func() { pollerErrors <- runWithRetry(ctx, "HDFS replication", poller.Run) }()

	// Per-dataset recovery readiness. The tracker hears every metastore event
	// the sink passes over and persists it before the checkpoint moves past
	// it; the service turns that record, the operator's attestations and
	// waivers, and the latest reconciliation into a verdict per dataset.
	datasets := readinessDatasets(dr.Readiness)
	readinessTracker := &readiness.Tracker{Datasets: datasets, Store: state}
	// The primary's table inventory: globs expanded and Hive ACID tables found
	// at the first check, not only once a reconciliation has run.
	readinessPrimary, closeReadinessPrimary, err := primaryCatalog(dr, resources.Kerberos)
	if err != nil {
		fmt.Fprintln(os.Stderr, "readiness inventory:", err)
		return 2
	}
	defer closeReadinessPrimary()
	readinessService := &readiness.Service{
		Datasets:     datasets,
		Store:        state,
		InScope:      scopeOf(filter),
		Primary:      readinessPrimary,
		InventoryFor: time.Minute,
		CacheFor:     2 * time.Second,
		Proxy:        proxyenv.Record(),
		Stream: func() readiness.Stream {
			return streamReadiness(&phase, state, replicationMetrics.MetadataLagSeconds(), dr.Readiness.MaxMetadataLag)
		},
	}
	registerReadinessMetrics(registry, readinessService, datasets)

	hmsErrors := make(chan error, 1)
	if hmsConfigured {
		hmsPoller, replayer, err := buildHMSPoller(dr, state, resources.Kerberos, filter, acidGuard)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		defer replayer.Close()
		hmsPoller.OnReplayFailure = replicationMetrics.MetadataReplayFailed
		hmsPoller.OnPollResult = replicationMetrics.MetadataPollResult
		// Without these a filter that excludes every metadata event looks
		// exactly like a cluster with no DDL: the watermark advances, nothing
		// fails, and the DR metastore stays empty.
		if sink, ok := hmsPoller.Sink.(*hmsstream.MetadataSink); ok {
			registry.CounterFunc("artio_dr_metadata_events_filtered_total",
				"Metastore events skipped as outside the configured scope.",
				func() float64 { return float64(sink.Filtered()) })
			registry.CounterFunc("artio_dr_metadata_events_replayed_total",
				"Metastore events applied to the DR metastore.",
				func() float64 { return float64(sink.Replayed()) })
			registry.CounterFunc("artio_dr_metadata_events_ignored_total",
				"Metastore events already applied or not replayable.",
				func() float64 { return float64(sink.Ignored()) })
			// Labelled by event type, from the bounded set the stream
			// normalises to (unknown vendor types are OTHER), so the series
			// count cannot grow with what a metastore invents.
			wireReadiness(sink, &hmsPoller, readinessTracker)
			sink.OnUnsupported = func(eventType string) {
				registry.Counter("artio_dr_metadata_events_unsupported_total",
					"In-scope metastore events this tier cannot replay (functions, "+
						"constraints, column statistics, vendor events), skipped rather "+
						"than stopping the stream. The DR metastore does not have them.",
					map[string]string{"event_type": eventType}).Inc()
			}
		}
		// Metadata-after-data ordering: hold HMS replay until the data plane
		// has completed a pass within the configured window, so a partition's
		// DDL never lands while its files are still queued or failing.
		// Published so a dashboard can draw the configured ordering budget
		// beside the measured lag. This tier has no delay buffer — the Java
		// engine's delay.windowMs has no counterpart here — so the gate is the
		// whole of its ordering policy, and its value is worth seeing.
		registry.Gauge("artio_dr_metadata_gate_seconds",
			"Configured metadata-after-data gate: how stale the data plane may "+
				"be before HMS replay pauses. 0 means the gate is disabled. This "+
				"tier has no delay buffer, so there is no delay.windowMs to report.",
			func() float64 {
				if dr.EventSource.MetadataGate <= 0 {
					return 0
				}
				return dr.EventSource.MetadataGate.Seconds()
			})
		if dr.EventSource.MetadataGate > 0 {
			gateWindow := dr.EventSource.MetadataGate
			hmsPoller.DataCurrent = func() bool {
				ts := atomic.LoadInt64(&lastHDFSPoll)
				return ts > 0 && time.Since(time.Unix(0, ts)) < gateWindow
			}
		}
		hmsPoller.Ready = func() { hmsReady.Store(true); refreshPhase() }
		refreshPhase()
		go func() { hmsErrors <- runWithRetry(ctx, "HMS replication", hmsPoller.Run) }()

		if dr.Readiness.ReconcileInterval > 0 && len(datasets) > 0 {
			reconciler, closeReconciler, err := buildReconciler(dr, resources.ReconcileClientsFrom(dr), scopeOf(filter))
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 2
			}
			defer closeReconciler()
			// A pass sees replication in flight; three poll intervals is
			// long enough for a change to land before a mismatch is re-read.
			reconciler.Settle = 3 * dr.EventSource.PollInterval
			go reconcilePeriodically(ctx, dr.Readiness.ReconcileInterval, state, reconciler, state, datasets)
		}
	} else {
		fmt.Fprintln(os.Stderr,
			"no HMS metadata sink configured: replicating data only; phase stays HDFS_LIVE")
	}

	// WORM journals buffer in memory between flushes. On a clean stop the
	// deferred flush below writes the tail; the ticker bounds how much a hard
	// kill can lose, since a delete or rename exists nowhere else.
	journalErrors := flushJournals(ctx, resources)
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		keys, err := resources.FlushJournals(flushCtx)
		if err != nil {
			fmt.Fprintln(os.Stderr, "final WORM journal flush failed:", err)
		}
		for _, key := range keys {
			fmt.Fprintln(os.Stderr, "WORM journal written:", key)
		}
	}()

	renewKerberos(ctx, resources)

	// Only values that can be sourced honestly are exposed: the audit gauges
	// and the catch-up counter are the Java engine's and stay absent here,
	// since a zero would read as healthy rather than as not-this-tier.
	started := time.Now()
	registry.Gauge("artio_dr_daemon_up_seconds",
		"Seconds since this daemon process started.",
		func() float64 { return time.Since(started).Seconds() })
	registry.Gauge("artio_dr_daemon_leader",
		"1 when this daemon holds active leadership, 0 when passive.",
		func() float64 {
			if strings.EqualFold(state.Role(), "ACTIVE") {
				return 1
			}
			return 0
		})
	registry.Gauge("artio_dr_daemon_phase",
		"Daemon phase as ordinal: 0=STARTING 1=SEEDING 2=CATCHING_UP_EDIT_LOG "+
			"3=CATCHING_UP_DISTCP 4=LIVE 5=STOPPING.",
		func() float64 { return phaseOrdinal(phase.Load()) })
	registry.Gauge("artio_dr_watermark_hdfs_tx_id",
		"Last replicated HDFS transaction id.",
		func() float64 {
			marks, err := state.ReadWatermarks()
			if err != nil {
				return -1
			}
			return float64(marks.LastHDFSTxID)
		})
	registry.Gauge("artio_dr_watermark_hms_event_id",
		"Last replicated HMS notification event id.",
		func() float64 {
			marks, err := state.ReadWatermarks()
			if err != nil {
				return -1
			}
			return float64(marks.LastHMSEventID)
		})
	// The Java ordinal has no HDFS_LIVE, so the exact phase is published
	// separately rather than folded into a number that would misreport it.
	for _, name := range []string{"STARTING", "HDFS_LIVE", "LIVE", "FAILED"} {
		phaseName := name
		registry.LabelledGauge("artio_dr_daemon_phase_info",
			"1 on the row naming the daemon's current phase.",
			map[string]string{"phase": phaseName},
			func() float64 {
				if current, _ := phase.Load().(string); current == phaseName {
					return 1
				}
				return 0
			})
	}

	// The admin listener binds loopback unless the config says otherwise —
	// a daemon started with defaults is not reachable from the network.
	adminOptions, err := adminSecurity(dr.Admin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "admin API:", err)
		return 2
	}
	server, err := admin.StartWithOptions(
		net.JoinHostPort(dr.Admin.BindAddress, strconv.Itoa(dr.Admin.HTTPPort)),
		daemonSnapshots{state: state, phase: &phase, acid: acidGuard, readiness: readinessService}, registry,
		adminOptions)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start admin server:", err)
		return 1
	}
	defer server.Close()
	fmt.Printf("Artio DR daemon listening on %s\n", server.URL())
	select {
	case <-ctx.Done():
		return 0
	case <-state.Lost():
		fmt.Fprintln(os.Stderr, "ZooKeeper session lost; stopping to prevent split brain")
		return 1
	case err := <-pollerErrors:
		phase.Store("FAILED")
		if err == nil {
			return 0
		}
		fmt.Fprintln(os.Stderr, "HDFS replication stopped:", err)
		return 1
	case err := <-hmsErrors:
		phase.Store("FAILED")
		if err == nil {
			return 0
		}
		fmt.Fprintln(os.Stderr, "HMS replication stopped:", err)
		return 1
	case err := <-journalErrors:
		phase.Store("FAILED")
		fmt.Fprintln(os.Stderr, "WORM journal flush failed:", err)
		return 1
	}
}

// runWithRetry keeps a poller alive across transient failures instead of
// exiting the daemon and leaning on systemd to restart it: a metastore blip
// or NameNode failover should cost seconds of lag, not a process restart.
//
// Leadership loss is not even a failure — a demoted node simply waits for
// promotion. Uninitialized watermarks and HMS notification gaps need an
// operator (seed handoff, bootstrap), so they are fatal immediately.
// Everything else backs off exponentially up to 30 seconds.
func runWithRetry(ctx context.Context, name string, run func(context.Context) error) error {
	delay := time.Second
	for {
		err := run(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isFatalStreamError(err) {
			return err
		}
		if !isLeadershipTransition(err) {
			fmt.Fprintf(os.Stderr, "%s failed, retrying in %s: %v\n", name, delay, err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			if delay < 30*time.Second {
				delay *= 2
			}
			continue
		}
		// Demoted mid-batch: retry on the next tick without backoff noise.
		delay = time.Second
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func isLeadershipTransition(err error) bool {
	return errors.Is(err, replication.ErrLeadershipLost) ||
		errors.Is(err, hmsstream.ErrLeadershipLost)
}

func isFatalStreamError(err error) bool {
	if errors.Is(err, replication.ErrUninitializedWatermark) ||
		errors.Is(err, hmsstream.ErrUninitializedWatermark) {
		return true
	}
	var gap hmsstream.NotificationGapError
	return errors.As(err, &gap)
}

// phaseOrdinal maps the daemon's phase onto the Java engine's ordinal so one
// dashboard panel reads both tiers. HDFS_LIVE has no Java equivalent: data
// replication is live while metadata replay is not, so it reports as LIVE here
// and artio_dr_daemon_phase_info carries the precise value.
func phaseOrdinal(current any) float64 {
	name, _ := current.(string)
	switch name {
	case "STARTING":
		return 0
	case "HDFS_LIVE", "LIVE":
		return 4
	case "FAILED":
		return 5
	default:
		return 0
	}
}

// metadataSinkConfigured reports whether any sink asks for HMS metadata replay.
func metadataSinkConfigured(dr daemonconfig.DRConfig) bool {
	for _, sink := range dr.Sinks {
		if strings.EqualFold(strings.TrimSpace(sink.Metadata.Kind), "HMS") &&
			strings.TrimSpace(sink.Metadata.HMS) != "" {
			return true
		}
	}
	return false
}

// newKerberosReplayer is a variable so a test can make the DR-side replayer
// fail to construct and prove that startup stops with the error.
var newKerberosReplayer = hmsthrift.NewKerberosReplayer

// buildHMSPoller wires the notification stream: read the primary's log over
// Thrift, rewrite locations onto the DR cluster, replay into the DR metastore.
//
// When Kerberos credentials are configured, both connections authenticate with
// SASL/GSSAPI using the metastore service principal (primary.hmsSpn, derived
// by default from the endpoint and the daemon's realm). A kerberized cluster
// that is offered plain Thrift refuses the API, so this is not optional there.
func buildHMSPoller(dr daemonconfig.DRConfig, state *zkstate.Client, kerberos *krbclient.Client,
	filter *replication.PathFilter, acidGuard *acid.Guard) (hmsstream.Poller, *hmsthrift.Replayer, error) {
	var chosen daemonconfig.MetadataSinkConfig
	for _, sink := range dr.Sinks {
		if strings.EqualFold(strings.TrimSpace(sink.Metadata.Kind), "HMS") &&
			strings.TrimSpace(sink.Metadata.HMS) != "" {
			chosen = sink.Metadata
			break
		}
	}
	if strings.TrimSpace(dr.Primary.HMS) == "" {
		return hmsstream.Poller{}, nil, errors.New("primary.hms is required to replicate metadata")
	}

	rewrite, err := hmsstream.NewLocationRewrite(
		chosen.LocationMode, chosen.SourcePrefix, chosen.TargetPrefix,
		chosen.StripAuthorities, chosen.SourceAliases...)
	if err != nil {
		return hmsstream.Poller{}, nil, fmt.Errorf("metadata location rewrite: %w", err)
	}

	var source hmsstream.Source = hmsthrift.NewClient(dr.Primary.HMS, 30*time.Second)
	var replayer *hmsthrift.Replayer
	if kerberos != nil {
		if strings.TrimSpace(dr.Primary.HMSSPN) == "" {
			return hmsstream.Poller{}, nil, errors.New(
				"kerberos is configured but no metastore service principal could be derived; set artio.dr.primary.hmsSpn")
		}
		kerberosSource, err := hmsthrift.NewKerberosClient(dr.Primary.HMS, 30*time.Second, kerberos, dr.Primary.HMSSPN)
		if err != nil {
			return hmsstream.Poller{}, nil, err
		}
		source = kerberosSource
		replayer, err = newKerberosReplayer(chosen.HMS, 30*time.Second, kerberos, dr.Primary.HMSSPN)
		if err != nil {
			return hmsstream.Poller{}, nil, fmt.Errorf("metastore replayer: %w", err)
		}
	} else {
		replayer = hmsthrift.NewReplayer(chosen.HMS, 30*time.Second)
	}
	poller := hmsstream.Poller{
		Source: source,
		State:  state,
		Sink: &hmsstream.MetadataSink{
			Rewrite:  rewrite,
			Replayer: replayer,
			// The SAME filter instance scopes both planes: a database or
			// table outside the configured globs never replays, exactly as
			// its files never copy. Nil scope would mean an exact mirror.
			//
			// The two planes are matched in DIFFERENT namespaces, which is
			// easy to miss: HDFS events carry filesystem paths, metadata
			// events carry /db[/table[/partition]]. A filter written only in
			// filesystem terms therefore excludes every metadata event, and
			// the daemon replicates data alone while reporting healthy. That
			// is what artio_dr_metadata_events_filtered_total is for.
			Scope: filter,
			ACID:  acidGuard,
		},
		PollInterval: dr.EventSource.PollInterval,
		BatchSize:    dr.EventSource.HMSBatchSize,
	}
	return poller, replayer, nil
}

// flushJournals periodically writes buffered WORM journal entries. A failure is
// fatal rather than logged: if the journal cannot be written, the record of
// deletes and renames is being lost silently, and continuing would leave a
// restore unable to reconstruct the logical history.
func flushJournals(ctx context.Context, resources *daemonruntime.HDFSResources) <-chan error {
	errors := make(chan error, 1)
	if len(resources.ObjectSinks) == 0 {
		return errors
	}
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				keys, err := resources.FlushJournals(ctx)
				for _, key := range keys {
					fmt.Fprintln(os.Stderr, "WORM journal written:", key)
				}
				if err != nil {
					errors <- err
					return
				}
			}
		}
	}()
	return errors
}

func renewKerberos(ctx context.Context, resources *daemonruntime.HDFSResources) {
	if resources.Kerberos == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// A failed renewal is logged and retried next tick: KDC blips
				// are transient, and a still-valid cached ticket means the
				// daemon should keep replicating while the KDC recovers.
				if err := resources.Kerberos.AffirmLogin(); err != nil {
					fmt.Fprintln(os.Stderr, "Kerberos renewal failed, will retry:", err)
				}
			}
		}
	}()
}

func runVerify(args []string) int {
	flags := flag.NewFlagSet("artio-drd verify", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	contextPath := flags.String("artio-orchestra-context", "",
		"non-secret execution context JSON; with --evidence-out, emits an evidence bundle")
	evidencePath := flags.String("evidence-out", "",
		"evidence bundle output path; requires --artio-orchestra-context")
	var healthURLs repeatedStrings
	flags.Var(&healthURLs, "health-url", "Artio DR /health endpoint; repeat for each instance")
	access := addAdminFlags(flags)
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if len(healthURLs) == 0 {
		fmt.Fprintln(os.Stderr, "--health-url is required")
		return 2
	}
	client, err := access.client(healthURLs)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	// A bundle needs both a context to stamp and somewhere to write it, so the
	// two are optional together. Health checking works without either.
	if (*contextPath == "") != (*evidencePath == "") {
		fmt.Fprintln(os.Stderr, "--artio-orchestra-context and --evidence-out must be given together")
		return 2
	}
	emitEvidence := *contextPath != ""

	var execContext governance.Context
	if emitEvidence {
		loaded, err := governance.LoadContext(*contextPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		execContext = loaded
	}
	runID, err := governance.NewRunID()
	if err != nil {
		fmt.Fprintln(os.Stderr, "generate run ID:", err)
		return 2
	}
	result := governance.Check(context.Background(), client, healthURLs, time.Now())
	result.Proxy = proxyenv.Record()
	if emitEvidence {
		if err := governance.WriteBundle(*evidencePath, execContext, runID, result); err != nil {
			fmt.Fprintln(os.Stderr, "write evidence bundle:", err)
			return 2
		}
	}
	if !result.Healthy {
		fmt.Fprintln(os.Stderr, "Artio DR assurance failed:", result.Reason)
		return 1
	}
	fmt.Println("Artio DR assurance succeeded:", runID)
	return 0
}

// wireReadiness has the tracker hear every event the sink passes over, and
// makes the poller persist that record before each checkpoint.
func wireReadiness(sink *hmsstream.MetadataSink, poller *hmsstream.Poller, tracker *readiness.Tracker) {
	sink.OnSkip = func(event hmsstream.Event, reason hmsstream.SkipReason) {
		tracker.Observe(readiness.Observation{
			EventID:   event.EventID,
			EventType: skippedType(event),
			Database:  event.Database,
			Table:     event.Table,
			Partition: event.PartitionSpec,
			At:        event.Timestamp,
			Reason:    string(reason),
		})
	}
	poller.BeforeCheckpoint = tracker.Flush
}

// skippedType names a skipped event for the readiness record: the normalised
// type, or the metastore's own name for a vendor event, so an operator sees
// what was actually missed.
func skippedType(event hmsstream.Event) string {
	if event.Type == hmsstream.EventOther && strings.TrimSpace(event.RawType) != "" {
		return strings.ToUpper(strings.TrimSpace(event.RawType))
	}
	return string(event.Type)
}

// streamReadiness is the stream half of the readiness report: live on both
// planes, metadata within its allowed lag.
func streamReadiness(phase *atomic.Value, state *zkstate.Client, lagSeconds float64, maxLag time.Duration) readiness.Stream {
	current, _ := phase.Load().(string)
	stream := readiness.Stream{
		Phase:              current,
		Role:               state.Role(),
		MetadataLagSeconds: lagSeconds,
		MaxMetadataLagSecs: maxLag.Seconds(),
	}
	marks, err := state.ReadWatermarks()
	if err == nil {
		stream.HDFSTxID, stream.HMSEventID = marks.LastHDFSTxID, marks.LastHMSEventID
	}
	switch {
	case !state.Connected():
		stream.Detail = "ZooKeeper is disconnected"
	case err != nil:
		stream.Detail = "watermarks unreadable: " + err.Error()
	case current != "LIVE":
		stream.Detail = "phase is " + current + "; LIVE means both the data and the metadata stream are applying " +
			"changes, and only the ACTIVE daemon reaches it"
	case lagSeconds > maxLag.Seconds():
		stream.Detail = fmt.Sprintf("metadata lag %.0fs exceeds artio.dr.readiness.maxMetadataLagMs (%s)",
			lagSeconds, maxLag)
	default:
		stream.CaughtUp = true
	}
	return stream
}

// registerReadinessMetrics publishes the verdict per dataset beside lag, so
// an alert can fire on "caught up but not ready".
func registerReadinessMetrics(registry *metrics.Registry, service *readiness.Service, datasets []readiness.Dataset) {
	registry.Gauge("artio_dr_recovery_ready",
		"1 when the stream is caught up AND every declared dataset is ready to serve from DR; 0 "+
			"otherwise. A caught-up stream alone does not make this 1. Details on /admin/readiness.",
		func() float64 {
			report, err := service.Report()
			if err != nil || !report.Ready {
				return 0
			}
			return 1
		})
	for _, dataset := range datasets {
		name := dataset.Name
		lookup := func() (readiness.DatasetReport, bool) {
			report, err := service.Report()
			if err != nil {
				return readiness.DatasetReport{}, false
			}
			return report.Dataset(name)
		}
		registry.LabelledGauge("artio_dr_dataset_ready",
			"1 when the declared dataset has no unwaived blocker: no skipped or excluded change it needs, and "+
				"its required reconciliation and authorization attestation are in place. Independent of lag.",
			map[string]string{"dataset": name},
			func() float64 {
				if report, ok := lookup(); ok && report.Ready {
					return 1
				}
				return 0
			})
		registry.LabelledGauge("artio_dr_dataset_blockers",
			"Unwaived reasons the declared dataset is not ready; -1 when the readiness record is unreadable.",
			map[string]string{"dataset": name},
			func() float64 {
				report, ok := lookup()
				if !ok {
					return -1
				}
				return float64(len(report.Blockers))
			})
		registry.LabelledGauge("artio_dr_dataset_waived_blockers",
			"Blockers an active waiver covers for the declared dataset. Each is still listed on /admin/readiness.",
			map[string]string{"dataset": name},
			func() float64 {
				report, ok := lookup()
				if !ok {
					return 0
				}
				return float64(len(report.Waived))
			})
	}
}

// reconcilePeriodically has the active daemon reconcile every declared
// dataset on an interval and record the result. A passive daemon skips its
// turn: one record per interval, from the node doing the replicating.
func reconcilePeriodically(ctx context.Context, interval time.Duration, role interface{ Role() string },
	reconciler readiness.Reconciler, store readiness.Store, datasets []readiness.Dataset) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if role.Role() != "ACTIVE" {
			continue
		}
		code := reconcileAndRecord(ctx, reconciler, store, datasets, "artio-drd (scheduled)", io.Discard)
		if code != 0 {
			fmt.Fprintln(os.Stderr, "artio-dr: scheduled reconciliation found a dataset that does not match "+
				"the primary; see /admin/readiness")
		}
	}
}
