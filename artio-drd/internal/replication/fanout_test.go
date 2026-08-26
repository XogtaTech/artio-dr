package replication

import (
	"context"
	"errors"
	"testing"
)

type recordingSink struct {
	operations []Operation
	err        error
}

func (sink *recordingSink) Apply(_ context.Context, operation Operation) error {
	sink.operations = append(sink.operations, operation)
	return sink.err
}

func TestFanoutRequiresEverySinkToSucceed(t *testing.T) {
	first := &recordingSink{}
	second := &recordingSink{err: errors.New("target unavailable")}
	third := &recordingSink{}
	fanout := FanoutSink{Sinks: []OperationSink{first, second, third}}

	err := fanout.Apply(context.Background(), Operation{TxID: 7, Kind: OperationCopy})
	if err == nil {
		t.Fatal("expected fanout failure")
	}
	if len(first.operations) != 1 || len(second.operations) != 1 || len(third.operations) != 0 {
		t.Fatalf("unexpected fanout calls: %d, %d, %d", len(first.operations), len(second.operations), len(third.operations))
	}
}

// One tree to Azure, another to GCS, both to the DR cluster — three sinks,
// two narrowed, one left open.
func TestRoutesSendEachTreeToItsOwnSinks(t *testing.T) {
	azure, gcs, dr := &recordingSink{}, &recordingSink{}, &recordingSink{}
	azureOnly, err := NewPathFilter([]string{"/warehouse/a/**"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	gcsOnly, err := NewPathFilter([]string{"/warehouse/b/**"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	fanout := FanoutSink{
		Sinks:  []OperationSink{azure, gcs, dr},
		Routes: []*PathFilter{azureOnly, gcsOnly, nil},
	}

	for _, path := range []string{"/warehouse/a/one.parq", "/warehouse/b/two.parq"} {
		if err := fanout.Apply(context.Background(),
			Operation{Kind: OperationCopy, SourcePath: path}); err != nil {
			t.Fatal(err)
		}
	}

	if len(azure.operations) != 1 || azure.operations[0].SourcePath != "/warehouse/a/one.parq" {
		t.Fatalf("azure took %v", paths(azure.operations))
	}
	if len(gcs.operations) != 1 || gcs.operations[0].SourcePath != "/warehouse/b/two.parq" {
		t.Fatalf("gcs took %v", paths(gcs.operations))
	}
	if len(dr.operations) != 2 {
		t.Fatalf("the unrouted DR sink should take both, took %v", paths(dr.operations))
	}
}

// A rename that moves a file out of a sink's tree still reaches that sink:
// it has to learn the file left, or it keeps a copy the primary no longer has.
func TestRenameReachesBothSidesOfTheMove(t *testing.T) {
	azure := &recordingSink{}
	azureOnly, _ := NewPathFilter([]string{"/warehouse/a/**"}, nil)
	fanout := FanoutSink{Sinks: []OperationSink{azure}, Routes: []*PathFilter{azureOnly}}

	err := fanout.Apply(context.Background(), Operation{
		Kind:       OperationRename,
		SourcePath: "/warehouse/a/moved.parq",
		DestPath:   "/warehouse/b/moved.parq",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(azure.operations) != 1 {
		t.Fatal("the sink holding the source was not told the file moved away")
	}
}

// No routes at all is the old behaviour: everything to everyone.
func TestNoRoutesBroadcastsAsBefore(t *testing.T) {
	one, two := &recordingSink{}, &recordingSink{}
	fanout := FanoutSink{Sinks: []OperationSink{one, two}}
	if err := fanout.Apply(context.Background(),
		Operation{Kind: OperationCopy, SourcePath: "/anywhere/x"}); err != nil {
		t.Fatal(err)
	}
	if len(one.operations) != 1 || len(two.operations) != 1 {
		t.Fatalf("broadcast changed: %d %d", len(one.operations), len(two.operations))
	}
}

func paths(operations []Operation) []string {
	out := make([]string, 0, len(operations))
	for _, operation := range operations {
		out = append(out, operation.SourcePath)
	}
	return out
}
