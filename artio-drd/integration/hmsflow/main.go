// Command hmsflow drives a metastore through the DDL an operator would run,
// so the replication flow can be watched end to end.
//
// It exists because the JVM clients are unusable here: apache/hive's CLI takes
// tens of minutes under amd64 emulation on Apple Silicon and schematool
// core-dumps outright. This speaks the metastore's own Thrift protocol through
// the same client the daemon replays with, natively, in about a second.
//
// The DDL is expressed as Hive notification bodies rather than as Thrift
// structs, because that is what Replayer.Apply already consumes — the same
// path the daemon uses when it writes into the DR metastore.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsthrift"
)

func main() {
	endpoint := flag.String("hms", "localhost:9083", "metastore host:port")
	timeout := flag.Duration("timeout", 3*time.Minute,
		"per-call timeout; the metastore touches HDFS on create and is slow under emulation")
	warehouse := flag.String("warehouse", "hdfs://primary-nn:8020/warehouse", "warehouse root")
	database := flag.String("database", "sales", "database to create")
	table := flag.String("table", "orders_tbl", "partitioned table to create")
	partitions := flag.String("partitions", "2026-08-01,2026-08-02,2026-08-03",
		"comma-separated dt partition values")
	flag.Parse()

	if err := run(*endpoint, *timeout, *warehouse, *database, *table,
		strings.Split(*partitions, ",")); err != nil {
		fmt.Fprintln(os.Stderr, "hmsflow:", err)
		os.Exit(1)
	}
}

func run(endpoint string, timeout time.Duration, warehouse, database, table string,
	partitionValues []string) error {

	replayer := hmsthrift.NewReplayer(endpoint, timeout)
	defer replayer.Close()
	ctx := context.Background()

	dbLocation := fmt.Sprintf("%s/%s.db", warehouse, database)
	tableLocation := fmt.Sprintf("%s/%s", dbLocation, table)

	// Re-running is expected while iterating, so an object that is already
	// there is reported and stepped over rather than treated as a failure.
	apply := func(kind hmsstream.EventType, body string) error {
		err := replayer.Apply(ctx, hmsstream.ReplayRequest{
			Event:         hmsstream.Event{Type: kind, Database: database, Table: table},
			RewrittenBody: body,
		})
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "already exists") {
			fmt.Printf("  (exists already, left alone)\n")
			return nil
		}
		return err
	}

	if err := apply(hmsstream.EventCreateDatabase,
		wrap("dbJson", databaseTJSON(database, dbLocation))); err != nil {
		return fmt.Errorf("create database %s: %w", database, err)
	}
	fmt.Printf("created database %s at %s\n", database, dbLocation)

	if err := apply(hmsstream.EventCreateTable,
		wrap("tableObjJson", tableTJSON(database, table, tableLocation))); err != nil {
		return fmt.Errorf("create table %s.%s: %w", database, table, err)
	}
	fmt.Printf("created table %s.%s at %s\n", database, table, tableLocation)

	for _, value := range partitionValues {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		location := fmt.Sprintf("%s/dt=%s", tableLocation, value)
		// Hive carries each partition as a JSON *string* of TJSON, which is
		// what partitionObjects unmarshals into.
		quoted, err := json.Marshal(partitionTJSON(database, table, value, location))
		if err != nil {
			return err
		}
		body := fmt.Sprintf(`{"partitionListJson":[%s]}`, quoted)
		if err := apply(hmsstream.EventAddPartition, body); err != nil {
			return fmt.Errorf("add partition dt=%s: %w", value, err)
		}
		fmt.Printf("added partition dt=%s at %s\n", value, location)
	}
	return nil
}

// wrap nests a TJSON object under a notification-body key. Hive embeds these
// as JSON *strings*, and embeddedObject accepts either form; the object form
// is used here because it keeps the escaping readable.
func wrap(key, tjson string) string {
	return fmt.Sprintf(`{%q:%s}`, key, tjson)
}

func databaseTJSON(name, location string) string {
	return fmt.Sprintf(`{
      "1":{"str":%q},
      "2":{"str":"created by hmsflow"},
      "3":{"str":%q},
      "4":{"map":["str","str",0,{}]}
    }`, name, location)
}

func fieldSchema(name, typeName string) string {
	return fmt.Sprintf(`{"1":{"str":%q},"2":{"str":%q},"3":{"str":""}}`, name, typeName)
}

func storageDescriptor(location string) string {
	columns := strings.Join([]string{
		fieldSchema("order_id", "bigint"),
		fieldSchema("customer", "string"),
		fieldSchema("amount", "double"),
	}, ",")
	return fmt.Sprintf(`{
      "1":{"lst":["rec",3,%s]},
      "2":{"str":%q},
      "3":{"str":"org.apache.hadoop.mapred.TextInputFormat"},
      "4":{"str":"org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"},
      "5":{"tf":0},
      "6":{"i32":-1},
      "7":{"rec":{
            "1":{"str":"orders_serde"},
            "2":{"str":"org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"},
            "3":{"map":["str","str",1,{"serialization.format":","}]}
          }},
      "8":{"lst":["str",0]},
      "9":{"lst":["rec",0]},
      "10":{"map":["str","str",0,{}]}
    }`, columns, location)
}

func tableTJSON(database, table, location string) string {
	return fmt.Sprintf(`{
      "1":{"str":%q},
      "2":{"str":%q},
      "3":{"str":"artio"},
      "4":{"i32":0},
      "5":{"i32":0},
      "6":{"i32":0},
      "7":{"rec":%s},
      "8":{"lst":["rec",1,%s]},
      "9":{"map":["str","str",2,{"EXTERNAL":"TRUE","external.table.purge":"true"}]},
      "12":{"str":"EXTERNAL_TABLE"}
    }`, table, database, storageDescriptor(location), fieldSchema("dt", "string"))
}

func partitionTJSON(database, table, value, location string) string {
	return fmt.Sprintf(`{
      "1":{"lst":["str",1,%q]},
      "2":{"str":%q},
      "3":{"str":%q},
      "4":{"i32":0},
      "5":{"i32":0},
      "6":{"rec":%s},
      "7":{"map":["str","str",0,{}]}
    }`, value, database, table, storageDescriptor(location))
}
