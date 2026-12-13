package replication

import (
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/acid"
	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

func TestTranslateRenameAcrossFilterBoundaries(t *testing.T) {
	filter, err := NewPathFilter([]string{"/warehouse/live/**"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	handler := OperationHandler{Filter: filter}
	tests := []struct {
		name string
		src  string
		dst  string
		kind OperationKind
	}{
		{name: "inside", src: "/warehouse/live/a", dst: "/warehouse/live/b", kind: OperationRename},
		{name: "into scope", src: "/staging/a", dst: "/warehouse/live/a", kind: OperationSubtreeSync},
		{name: "out of scope", src: "/warehouse/live/a", dst: "/archive/a", kind: OperationDelete},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			operation := handler.Translate(42, hdfs.DecodedInotifyEvent{Kind: hdfs.InotifyEventRename, Path: test.src, DestPath: test.dst})
			if operation == nil || operation.Kind != test.kind {
				t.Fatalf("operation = %#v, want %s", operation, test.kind)
			}
		})
	}
	if operation := handler.Translate(42, hdfs.DecodedInotifyEvent{Kind: hdfs.InotifyEventRename, Path: "/staging/a", DestPath: "/archive/a"}); operation != nil {
		t.Fatalf("out-of-scope rename produced %#v", operation)
	}
}

func TestTranslateUsesInodeTypeAndWaitsForFileClose(t *testing.T) {
	handler := OperationHandler{}
	directory := handler.Translate(7, hdfs.DecodedInotifyEvent{Kind: hdfs.InotifyEventCreate, INodeKind: hdfs.InotifyINodeDirectory, Path: "/warehouse/data.parq"})
	if directory == nil || directory.Kind != OperationMkdir {
		t.Fatalf("directory operation = %#v, want MKDIR", directory)
	}
	file := handler.Translate(8, hdfs.DecodedInotifyEvent{Kind: hdfs.InotifyEventCreate, INodeKind: hdfs.InotifyINodeFile, Path: "/warehouse/no-extension"})
	if file != nil {
		t.Fatalf("file CREATE should wait for CLOSE, got %#v", file)
	}
	closeOperation := handler.Translate(9, hdfs.DecodedInotifyEvent{Kind: hdfs.InotifyEventClose, Path: "/warehouse/no-extension", FileSize: 12})
	if closeOperation == nil || closeOperation.Kind != OperationCopy || closeOperation.FileSize != 12 {
		t.Fatalf("close operation = %#v, want COPY", closeOperation)
	}
}

func TestTranslateWithholdsACIDTables(t *testing.T) {
	guard := &acid.Guard{Logf: func(string, ...any) {}}
	guard.MarkTable("sales", "orders", "hdfs://primary:8020/warehouse/sales.db/orders", "transactional=true")
	handler := OperationHandler{ACID: guard}

	withheld := []hdfs.DecodedInotifyEvent{
		{Kind: hdfs.InotifyEventClose, Path: "/warehouse/sales.db/orders/000000_0", FileSize: 1},
		{Kind: hdfs.InotifyEventUnlink, Path: "/warehouse/sales.db/orders/000000_0"},
		{Kind: hdfs.InotifyEventCreate, INodeKind: hdfs.InotifyINodeDirectory, Path: "/warehouse/sales.db/other/delta_0000001_0000001_0000"},
		{Kind: hdfs.InotifyEventClose, Path: "/warehouse/sales.db/other/base_0000004/bucket_00000", FileSize: 1},
		// Hive commits by renaming a staged delta into the table.
		{Kind: hdfs.InotifyEventRename, Path: "/warehouse/sales.db/other/.hive-staging_1/-ext-10000/x",
			DestPath: "/warehouse/sales.db/other/delta_0000002_0000002_0000"},
	}
	for _, event := range withheld {
		if operation := handler.Translate(1, event); operation != nil {
			t.Fatalf("%s %s was translated to %+v; ACID paths must be withheld", event.Kind, event.Path, operation)
		}
	}
	if guard.FilesSkipped() != uint64(len(withheld)) {
		t.Fatalf("files skipped = %d, want %d", guard.FilesSkipped(), len(withheld))
	}
	if operation := handler.Translate(2, hdfs.DecodedInotifyEvent{Kind: hdfs.InotifyEventClose,
		Path: "/warehouse/sales.db/customers/part-0.parquet", FileSize: 1}); operation == nil {
		t.Fatal("an ordinary table's file was withheld")
	}
}
