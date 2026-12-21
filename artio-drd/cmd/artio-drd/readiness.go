package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonruntime"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsthrift"
	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/artio-drd/internal/readiness"
	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

func printReadinessUsage() {
	fmt.Fprintln(os.Stderr, `usage: artio-drd readiness <command> [options]

  check      --readiness-url URL [--readiness-url URL ...] [--dataset NAME ...] [--json] [--allow-empty]
             [--token-file FILE] [--ca-file FILE] [--cert-file FILE --key-file FILE]
             exit 0 when the active daemon's stream is caught up and every declared
             dataset (or every --dataset named) is ready; 1 otherwise, with reasons.
             No declared dataset is NOT READY unless --allow-empty.
  reconcile  <config.yaml> [--dataset NAME ...] [--by WHO] [--settle 10s]
             compare each dataset on DR with the primary and record the result
  attest     <config.yaml> --dataset NAME --status restored|not-restored --by WHO --note TEXT [--reference REF]
             record what the operator states about the dataset's authorization policies on DR
  waive      <config.yaml> --dataset NAME --condition COND --by WHO --reason TEXT --expires 72h
             COND is unsupported:<EVENT_TYPE>, excluded, reconciliation or authorization;
             --expires is required, at most 2160h (90 days); the waiver covers what is on
             record now (events, tables, the reconciliation run, the attestation) and no later
  unwaive    <config.yaml> --id WAIVER_ID --by WHO --reason TEXT`)
}

func runReadiness(args []string) int {
	if len(args) == 0 {
		printReadinessUsage()
		return 2
	}
	switch args[0] {
	case "check":
		return runReadinessCheck(args[1:], os.Stdout)
	case "reconcile", "attest", "waive", "unwaive":
	default:
		printReadinessUsage()
		return 2
	}
	rest, err := secretenv.Flags(args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "artio-drd:", err)
		return 2
	}
	if rest, err = linkpolicy.Flags(rest); err != nil {
		fmt.Fprintln(os.Stderr, "artio-drd:", err)
		return 2
	}
	if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
		fmt.Fprintf(os.Stderr, "artio-drd readiness %s: the daemon's config file comes first\n", args[0])
		printReadinessUsage()
		return 2
	}
	config, err := daemonconfig.Load(rest[0])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	dr := config.Artio.DR
	switch args[0] {
	case "reconcile":
		return runReadinessReconcile(dr, rest[1:], os.Stdout)
	case "attest":
		return withStore(dr, func(store readiness.Store) int { return runReadinessAttest(dr, store, rest[1:], os.Stdout) })
	case "waive":
		// The waiver is pinned to what is on record now, and that includes
		// the tables the primary's inventory finds, so the waive command
		// lists them exactly as the daemon does.
		kerberos, err := daemonruntime.LoginKerberos(dr)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if kerberos != nil {
			defer kerberos.Destroy()
		}
		primary, closePrimary, err := primaryCatalog(dr, kerberos)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
		defer closePrimary()
		return withStore(dr, func(store readiness.Store) int {
			return runReadinessWaive(dr, store, primary, rest[1:], os.Stdout)
		})
	default:
		return withStore(dr, func(store readiness.Store) int { return runReadinessUnwaive(store, rest[1:], os.Stdout) })
	}
}

// withStore opens the daemon's ZooKeeper namespace without standing for
// election, so an operator command can never take leadership from a daemon.
func withStore(dr daemonconfig.DRConfig, run func(readiness.Store) int) int {
	ctx, cancel := context.WithTimeout(context.Background(), dr.ZK.ConnectionTimeout+5*time.Second)
	defer cancel()
	client, err := zkstate.Open(ctx, dr.ZK.Connect, dr.ZK.Namespace, dr.ZK.SessionTimeout,
		dr.ZK.ConnectionTimeout, dr.ZK.DigestAuth)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer client.Close()
	return run(client)
}

// readinessDatasets converts the declared datasets.
func readinessDatasets(config daemonconfig.ReadinessConfig) []readiness.Dataset {
	datasets := make([]readiness.Dataset, 0, len(config.Datasets))
	for _, declared := range config.Datasets {
		datasets = append(datasets, readiness.Dataset{
			Name:     declared.Name,
			Database: declared.Database,
			Tables:   declared.Tables,
			Require: readiness.Requirements{
				Reconciliation:           declared.Require.Reconciliation,
				ReconciliationMaxAge:     time.Duration(declared.Require.ReconciliationMaxAgeMS) * time.Millisecond,
				AuthorizationAttestation: declared.Require.AuthorizationAttestation,
				AuthorizationMaxAge:      time.Duration(declared.Require.AuthorizationMaxAgeMS) * time.Millisecond,
				ToleratedEventTypes:      declared.Require.ToleratedEventTypes,
			},
		})
	}
	return datasets
}

// scopeOf tests a metastore object against the replication filter, in the
// /db[/table] namespace the metadata stream is filtered in.
func scopeOf(filter *replication.PathFilter) readiness.InScope {
	return func(database, table string) bool {
		path := "/" + database
		if table != "" {
			path += "/" + table
		}
		return filter.ShouldReplicate(path)
	}
}

func selectDatasets(all []readiness.Dataset, names []string) ([]readiness.Dataset, error) {
	if len(names) == 0 {
		return all, nil
	}
	var selected []readiness.Dataset
	for _, name := range names {
		found := false
		for _, dataset := range all {
			if dataset.Name == name {
				selected = append(selected, dataset)
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("dataset %q is not declared under artio.dr.readiness.datasets", name)
		}
	}
	return selected, nil
}

// catalog adapts the metastore client to what reconciliation reads.
type catalog struct{ client *hmsthrift.Client }

func (c catalog) TableNames(ctx context.Context, database string) ([]string, error) {
	return c.client.GetTables(ctx, database, "*")
}

func (c catalog) Table(ctx context.Context, database, table string) (readiness.TableInfo, error) {
	info, err := c.client.GetTable(ctx, database, table)
	if errors.Is(err, hmsthrift.ErrNoSuchTable) {
		return readiness.TableInfo{}, nil
	}
	if err != nil {
		return readiness.TableInfo{}, err
	}
	return readiness.TableInfo{Exists: true, TableType: info.TableType, Location: info.Location,
		Parameters: info.Parameters}, nil
}

func (c catalog) PartitionCount(ctx context.Context, database, table string) (int64, error) {
	names, err := c.client.GetPartitionNames(ctx, database, table, -1)
	return int64(len(names)), err
}

// metastoreClient connects to a metastore the way the metadata stream does.
func metastoreClient(dr daemonconfig.DRConfig, endpoint string, kerberos *krbclient.Client) (*hmsthrift.Client, error) {
	if kerberos == nil {
		return hmsthrift.NewClient(endpoint, 30*time.Second), nil
	}
	if strings.TrimSpace(dr.Primary.HMSSPN) == "" {
		return nil, errors.New(
			"kerberos is configured but no metastore service principal could be derived; set artio.dr.primary.hmsSpn")
	}
	return hmsthrift.NewKerberosClient(endpoint, 30*time.Second, kerberos, dr.Primary.HMSSPN)
}

// primaryCatalog connects to the primary metastore the readiness inventory
// lists each dataset's tables from. Without primary.hms it returns nil, and
// every dataset reports that its tables could not be listed.
func primaryCatalog(dr daemonconfig.DRConfig, kerberos *krbclient.Client) (readiness.Metastore, func(), error) {
	if strings.TrimSpace(dr.Primary.HMS) == "" {
		return nil, func() {}, nil
	}
	client, err := metastoreClient(dr, dr.Primary.HMS, kerberos)
	if err != nil {
		return nil, func() {}, err
	}
	return catalog{client}, func() { _ = client.Close() }, nil
}

// buildReconciler connects to both metastores the way the metadata stream
// does, and counts files on the clusters behind them.
func buildReconciler(dr daemonconfig.DRConfig, clients *daemonruntime.ReconcileClients,
	inScope readiness.InScope) (readiness.Reconciler, func(), error) {
	drHMS := ""
	for _, sink := range dr.Sinks {
		if strings.EqualFold(strings.TrimSpace(sink.Metadata.Kind), "HMS") && strings.TrimSpace(sink.Metadata.HMS) != "" {
			drHMS = sink.Metadata.HMS
			break
		}
	}
	if drHMS == "" || strings.TrimSpace(dr.Primary.HMS) == "" {
		return readiness.Reconciler{}, func() {}, errors.New(
			"reconciliation needs primary.hms and a sink with metadata.kind HMS")
	}
	primary, err := metastoreClient(dr, dr.Primary.HMS, clients.Kerberos)
	if err != nil {
		return readiness.Reconciler{}, func() {}, err
	}
	target, err := metastoreClient(dr, drHMS, clients.Kerberos)
	if err != nil {
		_ = primary.Close()
		return readiness.Reconciler{}, func() {}, err
	}
	reconciler := readiness.Reconciler{Primary: catalog{primary}, DR: catalog{target}, InScope: inScope}
	if clients.Source != nil && clients.MetadataTarget != nil {
		reconciler.PrimaryFiles = daemonruntime.HDFSFileCounter{Client: clients.Source}
		reconciler.DRFiles = daemonruntime.HDFSFileCounter{Client: clients.MetadataTarget}
	}
	return reconciler, func() { _ = primary.Close(); _ = target.Close() }, nil
}

func runReadinessReconcile(dr daemonconfig.DRConfig, args []string, out io.Writer) int {
	flags := flag.NewFlagSet("artio-drd readiness reconcile", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var names repeatedStrings
	flags.Var(&names, "dataset", "dataset to reconcile; repeat for several (default: every declared dataset)")
	by := flags.String("by", "artio-drd readiness reconcile", "who ran the reconciliation, as recorded")
	settle := flags.Duration("settle", 10*time.Second,
		"wait this long and re-check any mismatched table once, so a change still replicating is not divergence")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	datasets, err := selectDatasets(readinessDatasets(dr.Readiness), names)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if len(datasets) == 0 {
		fmt.Fprintln(os.Stderr, "no datasets are declared under artio.dr.readiness.datasets")
		return 2
	}
	filter, err := replication.NewPathFilter(dr.Filter.IncludeGlobs, dr.Filter.ExcludeGlobs)
	if err != nil {
		fmt.Fprintln(os.Stderr, "compile path filter:", err)
		return 2
	}
	clients, err := daemonruntime.BuildReconcileClients(dr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer clients.Close()
	reconciler, closeReconciler, err := buildReconciler(dr, clients, scopeOf(filter))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	defer closeReconciler()
	reconciler.Settle = *settle
	return withStore(dr, func(store readiness.Store) int {
		return reconcileAndRecord(context.Background(), reconciler, store, datasets, *by, out)
	})
}

// skippedNote qualifies a verdict whose run skipped tables: they were not
// compared, and each blocks readiness as an excluded table.
func skippedNote(result readiness.Reconciliation) string {
	if len(result.Skipped) == 0 {
		return ""
	}
	return fmt.Sprintf(" (%d table(s) not compared, each blocking readiness until waived)", len(result.Skipped))
}

// reconcileAndRecord reconciles each dataset and records each result, so the
// report and the gate see it. It returns 1 when any dataset failed.
func reconcileAndRecord(ctx context.Context, reconciler readiness.Reconciler, store readiness.Store,
	datasets []readiness.Dataset, by string, out io.Writer) int {
	exit := 0
	for _, dataset := range datasets {
		result := reconciler.Reconcile(ctx, dataset, by)
		if err := readiness.RecordReconciliation(store, result); err != nil {
			fmt.Fprintf(os.Stderr, "record reconciliation of %s: %v\n", dataset.Name, err)
			exit = 1
		}
		verdict := "PASSED"
		if !result.Passed {
			verdict = "FAILED"
			exit = 1
		}
		fmt.Fprintf(out, "%s: reconciliation %s — %d table(s) compared; partitions %d/%d, files %d/%d "+
			"(primary/DR, %d table(s) file-counted), %d Iceberg snapshot(s) compared\n",
			dataset.Name, verdict+skippedNote(result), result.TablesCompared, result.Totals.PrimaryPartitions, result.Totals.DRPartitions,
			result.Totals.PrimaryFiles, result.Totals.DRFiles, result.Totals.FilesCompared, result.Totals.SnapshotsCompared)
		if result.Error != "" {
			fmt.Fprintf(out, "  error: %s\n", result.Error)
		}
		for _, mismatch := range result.Mismatches {
			fmt.Fprintf(out, "  mismatch %s %s: primary %s, DR %s\n", mismatch.Object, mismatch.Check,
				mismatch.Primary, mismatch.DR)
		}
		if result.MismatchCount > len(result.Mismatches) {
			fmt.Fprintf(out, "  ... %d more mismatch(es)\n", result.MismatchCount-len(result.Mismatches))
		}
		for _, skipped := range result.Skipped {
			fmt.Fprintf(out, "  not compared, blocks readiness until waived: %s (%s)\n", skipped.Object, skipped.Reason)
		}
		for _, note := range result.Notes {
			fmt.Fprintf(out, "  note: %s\n", note)
		}
	}
	return exit
}

func runReadinessAttest(dr daemonconfig.DRConfig, store readiness.Store, args []string, out io.Writer) int {
	flags := flag.NewFlagSet("artio-drd readiness attest", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	dataset := flags.String("dataset", "", "declared dataset the attestation is about")
	status := flags.String("status", "", "restored or not-restored")
	by := flags.String("by", "", "who is attesting")
	note := flags.String("note", "", "what was restored, and how")
	reference := flags.String("reference", "", "optional change ticket or export reference")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if _, err := selectDatasets(readinessDatasets(dr.Readiness), []string{*dataset}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	attestation := readiness.Attestation{Dataset: *dataset, Status: *status, By: *by, Note: *note,
		Reference: *reference, At: time.Now().UTC()}
	if err := readiness.RecordAttestation(store, attestation); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Fprintf(out, "recorded: %s attests authorization for %s is %s\n", *by, *dataset, *status)
	return 0
}

func runReadinessWaive(dr daemonconfig.DRConfig, store readiness.Store, primary readiness.Metastore,
	args []string, out io.Writer) int {
	flags := flag.NewFlagSet("artio-drd readiness waive", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	datasetName := flags.String("dataset", "", "declared dataset the waiver is for")
	condition := flags.String("condition", "", "unsupported:<EVENT_TYPE>, excluded, reconciliation or authorization")
	by := flags.String("by", "", "who is waiving")
	reason := flags.String("reason", "", "why the dataset may be promoted despite this")
	expires := flags.Duration("expires", 0, "required lifetime, such as 72h; at most 2160h (90 days)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	datasets, err := selectDatasets(readinessDatasets(dr.Readiness), []string{*datasetName})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if err := readiness.ValidCondition(*condition); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if *expires <= 0 {
		fmt.Fprintf(os.Stderr, "--expires is required: every waiver expires, at most %s (90 days) after it is given\n",
			readiness.MaxWaiverLifetime)
		return 2
	}
	if *expires > readiness.MaxWaiverLifetime {
		fmt.Fprintf(os.Stderr, "--expires %s is longer than the %s (90 days) a waiver may last; for a standing "+
			"exception, change the dataset's declared requirements\n", *expires, readiness.MaxWaiverLifetime)
		return 2
	}
	now := time.Now().UTC()
	expiresAt := now.Add(*expires)
	waiver := readiness.Waiver{Dataset: *datasetName, Condition: *condition, By: *by, Reason: *reason, At: now,
		ExpiresAt: &expiresAt}

	// Every waiver is pinned to what is on record now, so a later skipped
	// event, a newly excluded table, a new reconciliation run or a new
	// attestation is judged on its own.
	state, err := readiness.LoadState(store)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	filter, err := replication.NewPathFilter(dr.Filter.IncludeGlobs, dr.Filter.ExcludeGlobs)
	if err != nil {
		fmt.Fprintln(os.Stderr, "compile path filter:", err)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	state.Inventories = readiness.TakeInventories(ctx, primary, datasets, now)
	cancel()
	report := readiness.Evaluate(datasets, state, readiness.Stream{}, scopeOf(filter), now)
	current := report.Datasets[0]
	if eventType, ok := strings.CutPrefix(*condition, readiness.ConditionUnsupportedPrefix); ok {
		var through *int64
		for _, summary := range current.Unsupported {
			if summary.EventType == eventType {
				last := summary.LastEventID
				through = &last
			}
		}
		if through == nil {
			fmt.Fprintf(os.Stderr, "no skipped %s events are recorded for %s, so there is nothing to waive; "+
				"to accept that type in advance, list it under require.toleratedEventTypes\n", eventType, *datasetName)
			return 2
		}
		waiver.ThroughEventID = through
	}
	if *condition == readiness.ConditionExcluded {
		if len(current.Excluded) == 0 {
			fmt.Fprintf(os.Stderr, "nothing is excluded from %s, so there is nothing to waive\n", *datasetName)
			return 2
		}
		for _, item := range current.Excluded {
			waiver.Items = append(waiver.Items, item.Object)
		}
	}
	if *condition == readiness.ConditionReconciliation || *condition == readiness.ConditionAuthorization {
		if !blocking(current, *condition) {
			fmt.Fprintf(os.Stderr, "%s does not block %s now, so there is nothing to waive\n", *condition, *datasetName)
			return 2
		}
		if *condition == readiness.ConditionReconciliation {
			if current.Reconciliation != nil && current.Reconciliation.Unreadable != "" {
				fmt.Fprintf(os.Stderr, "%s; a waiver cannot cover a record that cannot be read: run `artio-drd "+
					"readiness reconcile <config> --dataset %s`\n", current.Reconciliation.Unreadable, *datasetName)
				return 2
			}
			run := readiness.RecordKey(current.Reconciliation)
			waiver.ReconciliationID = &run
		} else {
			attestation := readiness.AttestationKey(current.Authorization.Latest)
			waiver.AttestationID = &attestation
		}
	}
	recorded, err := readiness.AddWaiver(store, waiver)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Fprintf(out, "recorded waiver %s: %s waives %s for %s until %s\n", recorded.ID, recorded.By,
		recorded.Condition, recorded.Dataset, recorded.ExpiresAt.Format(time.RFC3339))
	return 0
}

// blocking reports whether a condition blocks the dataset now, waived or not.
func blocking(dataset readiness.DatasetReport, condition string) bool {
	for _, blocker := range dataset.Blockers {
		if blocker.Condition == condition {
			return true
		}
	}
	for _, waived := range dataset.Waived {
		if waived.Condition == condition {
			return true
		}
	}
	return false
}

func runReadinessUnwaive(store readiness.Store, args []string, out io.Writer) int {
	flags := flag.NewFlagSet("artio-drd readiness unwaive", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	id := flags.String("id", "", "waiver ID to revoke")
	by := flags.String("by", "", "who is revoking it")
	reason := flags.String("reason", "", "why")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if err := readiness.RevokeWaiver(store, *id, *by, *reason, time.Now().UTC()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Fprintf(out, "revoked waiver %s\n", *id)
	return 0
}

// runReadinessCheck is the promotion gate: it asks the fleet's active daemon
// for its report and exits 0 only when the stream is caught up and every
// declared dataset — or every dataset named — is ready.
func runReadinessCheck(args []string, out io.Writer) int {
	flags := flag.NewFlagSet("artio-drd readiness check", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var urls, names repeatedStrings
	flags.Var(&urls, "readiness-url", "a daemon's /admin/readiness endpoint; repeat for each instance")
	flags.Var(&names, "dataset", "gate on this dataset only; repeat for several (default: every declared dataset)")
	asJSON := flags.Bool("json", false, "print the active daemon's report as JSON instead of text")
	allowEmpty := flags.Bool("allow-empty", false,
		"accept a daemon with no declared datasets, gating on the stream alone (otherwise NOT READY)")
	access := addAdminFlags(flags)
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if len(urls) == 0 {
		fmt.Fprintln(os.Stderr, "--readiness-url is required")
		return 2
	}
	client, err := access.client(urls)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var active *readiness.Report
	var raw []byte
	for _, url := range urls {
		report, payload, err := fetchReadiness(client, url)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", url, err)
			continue
		}
		if strings.EqualFold(report.Stream.Role, "ACTIVE") {
			active, raw = &report, payload
			break
		}
	}
	if active == nil {
		fmt.Fprintln(os.Stderr, "NOT READY: no instance reported itself ACTIVE")
		return 1
	}
	ready, reasons := verdict(*active, names, *allowEmpty)
	if *asJSON {
		// The report alone, for a script; the exit status is the verdict.
		_, _ = out.Write(raw)
	} else {
		printReport(out, *active, names)
		for _, reason := range reasons {
			fmt.Fprintln(out, "NOT READY:", reason)
		}
		if ready {
			fmt.Fprintln(out, "READY")
		}
	}
	if !ready {
		return 1
	}
	return 0
}

func fetchReadiness(client *http.Client, url string) (readiness.Report, []byte, error) {
	response, err := client.Get(url)
	if err != nil {
		return readiness.Report{}, nil, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		return readiness.Report{}, nil, err
	}
	var failure struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(payload, &failure) == nil && failure.Error != "" {
		return readiness.Report{}, nil, errors.New(failure.Error)
	}
	// Strict: a report field this build does not know, or one it expects in
	// another shape, is an unreadable gate input, never a field read as empty.
	var report readiness.Report
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&report)
	if err == nil && !errors.Is(decoder.Decode(&struct{}{}), io.EOF) {
		err = errors.New("unexpected data after the report")
	}
	if err != nil {
		return readiness.Report{}, nil, fmt.Errorf("parse readiness report (HTTP %d): %w", response.StatusCode, err)
	}
	return report, payload, nil
}

// verdict decides the gate: every declared dataset, or only the datasets
// named — an operator promoting one workload gates on that workload. A daemon with no
// declared dataset is not ready unless allowEmpty, and then gates on the
// stream alone.
func verdict(report readiness.Report, names []string, allowEmpty bool) (bool, []string) {
	if len(names) == 0 {
		if len(report.Datasets) > 0 {
			return report.Ready, report.Reasons
		}
		if !allowEmpty {
			reasons := report.Reasons
			if !contains(reasons, readiness.NoDatasetsReason) {
				reasons = append(reasons, readiness.NoDatasetsReason)
			}
			return false, reasons
		}
		if !report.Stream.CaughtUp {
			return false, []string{"replication stream is not caught up: " + report.Stream.Detail}
		}
		return true, nil
	}
	var reasons []string
	if !report.Stream.CaughtUp {
		reasons = append(reasons, "replication stream is not caught up: "+report.Stream.Detail)
	}
	for _, name := range names {
		dataset, ok := report.Dataset(name)
		switch {
		case !ok:
			reasons = append(reasons, fmt.Sprintf("dataset %s is not declared on the daemon", name))
		case !dataset.Ready:
			reasons = append(reasons, fmt.Sprintf("dataset %s is not ready: %s", name, dataset.Blockers[0].Reason))
		}
	}
	return len(reasons) == 0, reasons
}

func printReport(out io.Writer, report readiness.Report, names []string) {
	stream := report.Stream
	state := "caught up"
	if !stream.CaughtUp {
		state = "NOT caught up (" + stream.Detail + ")"
	}
	fmt.Fprintf(out, "stream: %s, %s — HMS event %d, HDFS txid %d, metadata lag %.0fs\n",
		stream.Phase, state, stream.HMSEventID, stream.HDFSTxID, stream.MetadataLagSeconds)
	for _, dataset := range report.Datasets {
		if len(names) > 0 && !contains(names, dataset.Name) {
			continue
		}
		status := "ready"
		if !dataset.Ready {
			status = "NOT READY"
		}
		fmt.Fprintf(out, "dataset %s: %s\n", dataset.Name, status)
		for _, blocker := range dataset.Blockers {
			fmt.Fprintf(out, "  blocked [%s]: %s\n    action: %s\n", blocker.Condition, blocker.Reason, blocker.Action)
		}
		for _, waived := range dataset.Waived {
			fmt.Fprintf(out, "  waived [%s] by %s (%s, waiver %s): %s\n", waived.Condition, waived.Waiver.By,
				waived.Waiver.Reason, waived.Waiver.ID, waived.Reason)
		}
	}
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}
