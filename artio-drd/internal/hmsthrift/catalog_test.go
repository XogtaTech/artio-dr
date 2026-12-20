package hmsthrift

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// readArgs decodes a call's string and i16 arguments by field id.
func readArgs(r *reader) (map[int16]string, int16) {
	args := map[int16]string{}
	var max int16
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil || fieldType == typeStop {
			return args, max
		}
		switch fieldType {
		case typeString:
			args[id], _ = r.readString()
		case typeI16:
			max, _ = r.readI16()
		default:
			_ = r.skipValue(fieldType)
		}
	}
}

func writeStringList(w *writer, values ...string) {
	w.writeByte(typeString)
	w.writeI32(int32(len(values)))
	for _, value := range values {
		w.writeString(value)
	}
}

func TestCatalogReadsTablesPartitionsAndTableFields(t *testing.T) {
	var seen []map[int16]string
	var seenMax int16
	fake := startFake(t, func(method string, r *reader) []byte {
		args, max := readArgs(r)
		seen = append(seen, args)
		w := replyHeader(method)
		switch method {
		case "get_tables":
			w.writeFieldBegin(typeList, 0)
			writeStringList(w, "entries", "acct_eu")
		case "get_partition_names":
			seenMax = max
			w.writeFieldBegin(typeList, 0)
			writeStringList(w, "dt=1", "dt=2", "dt=3")
		case "get_table":
			if args[2] == "missing" {
				// get_table's o2 is NoSuchObjectException, with Hive's own text.
				w.writeFieldBegin(typeStruct, 2)
				w.writeFieldBegin(typeString, 1)
				w.writeString("hive.finance.missing table not found")
				w.writeFieldStop()
				break
			}
			w.writeFieldBegin(typeStruct, 0)
			w.writeFieldBegin(typeString, 1)
			w.writeString("acct_eu")
			w.writeFieldBegin(typeString, 2)
			w.writeString("finance")
			w.writeFieldBegin(typeI32, 4) // createTime, skipped
			w.writeI32(1700000000)
			w.writeFieldBegin(typeStruct, 7) // sd
			w.writeFieldBegin(typeList, 1)   // cols, skipped
			w.writeByte(typeStruct)
			w.writeI32(1)
			w.writeFieldBegin(typeString, 1)
			w.writeString("id")
			w.writeFieldStop()
			w.writeFieldBegin(typeString, 2)
			w.writeString("hdfs://nn:8020/warehouse/finance/acct_eu")
			w.writeFieldStop()
			w.writeFieldBegin(typeMap, 9)
			w.writeByte(typeString)
			w.writeByte(typeString)
			w.writeI32(2)
			w.writeString("table_type")
			w.writeString("ICEBERG")
			w.writeString("current-snapshot-id")
			w.writeString("77")
			w.writeFieldBegin(typeString, 12)
			w.writeString("EXTERNAL_TABLE")
			w.writeFieldStop()
		}
		w.writeFieldStop()
		return w.buf
	})
	client := NewClient(fake.addr(), 5*time.Second)
	defer client.Close()
	ctx := context.Background()

	tables, err := client.GetTables(ctx, "finance", "*")
	if err != nil || !reflect.DeepEqual(tables, []string{"entries", "acct_eu"}) {
		t.Fatalf("tables = %v, %v", tables, err)
	}
	partitions, err := client.GetPartitionNames(ctx, "finance", "entries", -1)
	if err != nil || len(partitions) != 3 || seenMax != -1 {
		t.Fatalf("partitions = %v (max %d), %v", partitions, seenMax, err)
	}
	table, err := client.GetTable(ctx, "finance", "acct_eu")
	if err != nil {
		t.Fatal(err)
	}
	want := Table{Database: "finance", Name: "acct_eu", Location: "hdfs://nn:8020/warehouse/finance/acct_eu",
		TableType: "EXTERNAL_TABLE", Parameters: map[string]string{"table_type": "ICEBERG", "current-snapshot-id": "77"}}
	if !reflect.DeepEqual(table, want) {
		t.Fatalf("table = %+v", table)
	}
	// The connection is still usable after a declared exception.
	if _, err := client.GetTable(ctx, "finance", "missing"); !errors.Is(err, ErrNoSuchTable) {
		t.Fatalf("missing table error = %v", err)
	}
	if _, err := client.GetTables(ctx, "finance", "*"); err != nil {
		t.Fatalf("call after a declared exception: %v", err)
	}
	if seen[0][1] != "finance" || seen[0][2] != "*" || seen[2][2] != "acct_eu" {
		t.Fatalf("request arguments = %v", seen)
	}
}

func TestGetTableMetaExceptionIsAnError(t *testing.T) {
	fake := startFake(t, func(method string, r *reader) []byte {
		readArgs(r)
		w := replyHeader(method)
		w.writeFieldBegin(typeStruct, 1)
		w.writeFieldBegin(typeString, 1)
		w.writeString("backing database unavailable")
		w.writeFieldStop()
		w.writeFieldStop()
		return w.buf
	})
	client := NewClient(fake.addr(), 5*time.Second)
	defer client.Close()
	_, err := client.GetTable(context.Background(), "finance", "entries")
	if err == nil || errors.Is(err, ErrNoSuchTable) {
		t.Fatalf("a MetaException must not read as a missing table: %v", err)
	}
}
