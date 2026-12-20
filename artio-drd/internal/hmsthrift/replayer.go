package hmsthrift

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
)

// Replayer applies notification events to the DR metastore, satisfying
// hmsstream.Replayer.
//
// Every metastore object it sends comes from the notification body, which Hive
// writes as TJSONProtocol, transcoded straight to the binary protocol. Nothing
// is re-modelled in Go, so fields this code has never heard of survive the
// round trip.
//
// Only database, table and partition create, alter and drop are supported.
// Event.Replayable filters out the transactional events (OPEN_TXN, COMMIT_TXN,
// ALLOC_WRITE_ID, ACID_WRITE and the like) and INSERT, and nothing else:
// functions, constraints, column statistics, catalogs, schema registry and
// vendor events all reach the sink, which asks Supports first and skips and
// counts what this replayer cannot apply (MetadataSink.skipUnsupported)
// rather than stopping the stream on it. Apply returns ErrUnsupportedEvent for
// anything outside the list, which the sink treats the same way.
type Replayer struct {
	client *Client
}

func NewReplayer(endpoint string, timeout time.Duration) *Replayer {
	return &Replayer{client: NewClient(endpoint, timeout)}
}

// NewKerberosReplayer replays into a metastore that requires SASL/GSSAPI,
// sharing one Kerberos login with the source client.
func NewKerberosReplayer(endpoint string, timeout time.Duration, kerberos *krbclient.Client, spn string) (*Replayer, error) {
	client, err := NewKerberosClient(endpoint, timeout, kerberos, spn)
	if err != nil {
		return nil, err
	}
	return &Replayer{client: client}, nil
}

func (r *Replayer) Close() error { return r.client.Close() }

var supported = map[hmsstream.EventType]bool{
	hmsstream.EventCreateDatabase: true,
	hmsstream.EventAlterDatabase:  true,
	hmsstream.EventDropDatabase:   true,
	hmsstream.EventCreateTable:    true,
	hmsstream.EventAlterTable:     true,
	hmsstream.EventDropTable:      true,
	hmsstream.EventAddPartition:   true,
	hmsstream.EventAlterPartition: true,
	hmsstream.EventDropPartition:  true,
}

func (r *Replayer) Supports(eventType hmsstream.EventType) bool { return supported[eventType] }

func (r *Replayer) Apply(ctx context.Context, request hmsstream.ReplayRequest) error {
	// RewrittenBody, not the raw body: the sink has already repointed locations
	// at the DR cluster. Replaying the original would register tables whose
	// storage still names the primary.
	var body map[string]json.RawMessage
	if err := json.Unmarshal([]byte(request.RewrittenBody), &body); err != nil {
		return fmt.Errorf("hmsthrift: event %d body is not JSON: %w", request.Event.EventID, err)
	}

	switch request.Event.Type {
	case hmsstream.EventCreateDatabase:
		return r.createDatabase(ctx, body)
	case hmsstream.EventAlterDatabase:
		return r.alterDatabase(ctx, request.Event, body)
	case hmsstream.EventDropDatabase:
		return r.dropDatabase(ctx, request.Event)
	case hmsstream.EventCreateTable:
		return r.createTable(ctx, body)
	case hmsstream.EventAlterTable:
		return r.alterTable(ctx, request.Event, body)
	case hmsstream.EventDropTable:
		return r.dropTable(ctx, request.Event)
	case hmsstream.EventAddPartition:
		return r.addPartitions(ctx, body)
	case hmsstream.EventAlterPartition:
		return r.alterPartition(ctx, request.Event, body)
	case hmsstream.EventDropPartition:
		return r.dropPartitions(ctx, request.Event, body)
	default:
		return fmt.Errorf("%w: %s", hmsstream.ErrUnsupportedEvent, request.Event.Type)
	}
}

// embeddedObject pulls one of the *Json fields out of a notification body. Hive
// stores them as a JSON *string* containing TJSON, so it is unquoted first.
func embeddedObject(body map[string]json.RawMessage, key string) (json.RawMessage, error) {
	raw, ok := body[key]
	if !ok {
		return nil, fmt.Errorf("hmsthrift: notification body has no %q", key)
	}
	var inner string
	if err := json.Unmarshal(raw, &inner); err != nil {
		// Some Hive versions embed the object directly rather than as a string.
		return raw, nil
	}
	return json.RawMessage(inner), nil
}

func bodyString(body map[string]json.RawMessage, key string) (string, error) {
	raw, ok := body[key]
	if !ok {
		return "", fmt.Errorf("hmsthrift: notification body has no %q", key)
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("hmsthrift: %q is not a string: %w", key, err)
	}
	return value, nil
}

// invoke sends a call whose result carries no value worth reading, and reports
// any declared exception. Metastore write calls are idempotent enough for
// replay only in the sense that re-applying a create fails loudly; the poller's
// watermark is what prevents re-delivery.
func (r *Replayer) invoke(ctx context.Context, method string, args func(*writer)) error {
	r.client.mu.Lock()
	defer r.client.mu.Unlock()

	result, err := r.client.call(ctx, method, args)
	if err != nil {
		return err
	}
	// The value is consumed, not ignored: add_partitions returns an i32 and
	// leaving it on the wire desynchronises the next call on this connection.
	if err := r.client.readResult(result, func(res *reader, fieldType byte) error {
		return res.skipValue(fieldType)
	}); err != nil {
		_ = r.client.dropLocked()
		return fmt.Errorf("hmsthrift: %s: %w", method, err)
	}
	return nil
}

func (r *Replayer) createDatabase(ctx context.Context, body map[string]json.RawMessage) error {
	database, err := embeddedObject(body, "dbJson")
	if err != nil {
		return err
	}
	return r.invoke(ctx, "create_database", func(w *writer) {
		w.writeFieldBegin(typeStruct, 1)
		_ = transcodeStructJSON(w, database)
		w.writeFieldStop()
	})
}

// alterDatabase sends the post-image: alter_database(1: string dbname,
// 2: Database db). Hive's ALTER_DATABASE body carries both images, as
// dbObjBeforeJson and dbObjAfterJson; only the after one is wanted.
func (r *Replayer) alterDatabase(ctx context.Context, event hmsstream.Event, body map[string]json.RawMessage) error {
	database, err := embeddedObject(body, "dbObjAfterJson")
	if err != nil {
		return err
	}
	name := event.Database
	if name == "" {
		if name, err = bodyString(body, "db"); err != nil {
			return err
		}
	}
	return r.invoke(ctx, "alter_database", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(name)
		w.writeFieldBegin(typeStruct, 2)
		_ = transcodeStructJSON(w, database)
		w.writeFieldStop()
	})
}

func (r *Replayer) dropDatabase(ctx context.Context, event hmsstream.Event) error {
	// deleteData=false: the DR filesystem is managed by HDFS replication, and a
	// metastore-driven delete would race it. cascade=true so the drop is not
	// refused by tables the catalog still holds.
	return r.invoke(ctx, "drop_database", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(event.Database)
		w.writeFieldBegin(typeBool, 2)
		w.writeByte(0) // deleteData
		w.writeFieldBegin(typeBool, 3)
		w.writeByte(1) // cascade
		w.writeFieldStop()
	})
}

func (r *Replayer) createTable(ctx context.Context, body map[string]json.RawMessage) error {
	table, err := embeddedObject(body, "tableObjJson")
	if err != nil {
		return err
	}
	return r.invoke(ctx, "create_table", func(w *writer) {
		w.writeFieldBegin(typeStruct, 1)
		_ = transcodeStructJSON(w, table)
		w.writeFieldStop()
	})
}

func (r *Replayer) alterTable(ctx context.Context, event hmsstream.Event, body map[string]json.RawMessage) error {
	table, err := embeddedObject(body, "tableObjAfterJson")
	if err != nil {
		// Older bodies carry only the post-image under the create-time key.
		if table, err = embeddedObject(body, "tableObjJson"); err != nil {
			return err
		}
	}
	return r.invoke(ctx, "alter_table", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(event.Database)
		w.writeFieldBegin(typeString, 2)
		w.writeString(event.Table)
		w.writeFieldBegin(typeStruct, 3)
		_ = transcodeStructJSON(w, table)
		w.writeFieldStop()
	})
}

func (r *Replayer) dropTable(ctx context.Context, event hmsstream.Event) error {
	return r.invoke(ctx, "drop_table", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(event.Database)
		w.writeFieldBegin(typeString, 2)
		w.writeString(event.Table)
		w.writeFieldBegin(typeBool, 3)
		w.writeByte(0) // deleteData — HDFS replication owns the files
		w.writeFieldStop()
	})
}

// partitionObjects returns the TJSON partition objects a body carries. Hive
// writes them as a JSON array of strings, each holding one TJSON partition.
func partitionObjects(body map[string]json.RawMessage, key string) ([]json.RawMessage, error) {
	raw, ok := body[key]
	if !ok {
		return nil, fmt.Errorf("hmsthrift: notification body has no %q", key)
	}
	var encoded []string
	if err := json.Unmarshal(raw, &encoded); err != nil {
		return nil, fmt.Errorf("hmsthrift: %q is not a list of objects: %w", key, err)
	}
	out := make([]json.RawMessage, 0, len(encoded))
	for _, item := range encoded {
		out = append(out, json.RawMessage(item))
	}
	return out, nil
}

func (r *Replayer) addPartitions(ctx context.Context, body map[string]json.RawMessage) error {
	partitions, err := partitionObjects(body, "partitionListJson")
	if err != nil {
		return err
	}
	if len(partitions) == 0 {
		return nil
	}
	return r.invoke(ctx, "add_partitions", func(w *writer) {
		w.writeFieldBegin(typeList, 1)
		w.writeByte(typeStruct)
		w.writeI32(int32(len(partitions))) // #nosec G115 -- a Thrift length: the slice is built in memory by the daemon and is far below 2^31
		for _, partition := range partitions {
			_ = transcodeStructJSON(w, partition)
		}
		w.writeFieldStop()
	})
}

func (r *Replayer) alterPartition(ctx context.Context, event hmsstream.Event, body map[string]json.RawMessage) error {
	partition, err := embeddedObject(body, "partitionObjAfterJson")
	if err != nil {
		return err
	}
	return r.invoke(ctx, "alter_partition", func(w *writer) {
		w.writeFieldBegin(typeString, 1)
		w.writeString(event.Database)
		w.writeFieldBegin(typeString, 2)
		w.writeString(event.Table)
		w.writeFieldBegin(typeStruct, 3)
		_ = transcodeStructJSON(w, partition)
		w.writeFieldStop()
	})
}

// dropPartitions issues one drop_partition per partition. The body carries
// partition key/value maps rather than full objects, and drop_partition takes
// the ordered value list, so the order is taken from the table's partition
// keys as Hive recorded them in the message.
func (r *Replayer) dropPartitions(ctx context.Context, event hmsstream.Event, body map[string]json.RawMessage) error {
	raw, ok := body["partitions"]
	if !ok {
		return fmt.Errorf("hmsthrift: DROP_PARTITION body has no %q", "partitions")
	}
	var specs []map[string]string
	if err := json.Unmarshal(raw, &specs); err != nil {
		return fmt.Errorf("hmsthrift: DROP_PARTITION partitions: %w", err)
	}

	keyOrder, err := partitionKeyOrder(body)
	if err != nil {
		return err
	}

	for _, spec := range specs {
		values := make([]string, 0, len(spec))
		for _, key := range keyOrder {
			value, ok := spec[key]
			if !ok {
				return fmt.Errorf("hmsthrift: DROP_PARTITION spec is missing key %q", key)
			}
			values = append(values, value)
		}
		if err := r.invoke(ctx, "drop_partition", func(w *writer) {
			w.writeFieldBegin(typeString, 1)
			w.writeString(event.Database)
			w.writeFieldBegin(typeString, 2)
			w.writeString(event.Table)
			w.writeFieldBegin(typeList, 3)
			w.writeByte(typeString)
			w.writeI32(int32(len(values))) // #nosec G115 -- a Thrift length: the slice is built in memory by the daemon and is far below 2^31
			for _, value := range values {
				w.writeString(value)
			}
			w.writeFieldBegin(typeBool, 4)
			w.writeByte(0) // deleteData
			w.writeFieldStop()
		}); err != nil {
			return err
		}
	}
	return nil
}

// partitionKeyOrder reads the table object's partitionKeys (field 8, a list of
// FieldSchema whose field 1 is the name). drop_partition is positional, so
// taking key order from the map would be a coin flip.
func partitionKeyOrder(body map[string]json.RawMessage) ([]string, error) {
	table, err := embeddedObject(body, "tableObjJson")
	if err != nil {
		return nil, fmt.Errorf("hmsthrift: DROP_PARTITION needs the table object for key order: %w", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(table, &fields); err != nil {
		return nil, fmt.Errorf("hmsthrift: table object: %w", err)
	}
	raw, ok := fields["8"] // Table.partitionKeys
	if !ok {
		return nil, fmt.Errorf("hmsthrift: table object carries no partition keys")
	}
	_, listValue, err := splitTagged(raw)
	if err != nil {
		return nil, err
	}
	var parts []json.RawMessage
	if err := json.Unmarshal(listValue, &parts); err != nil || len(parts) < 2 {
		return nil, fmt.Errorf("hmsthrift: partition key list is malformed")
	}
	names := make([]string, 0, len(parts)-2)
	for _, element := range parts[2:] {
		var schema map[string]json.RawMessage
		if err := json.Unmarshal(element, &schema); err != nil {
			return nil, fmt.Errorf("hmsthrift: partition key: %w", err)
		}
		_, nameValue, err := splitTagged(schema["1"]) // FieldSchema.name
		if err != nil {
			return nil, err
		}
		var name string
		if err := json.Unmarshal(nameValue, &name); err != nil {
			return nil, fmt.Errorf("hmsthrift: partition key name: %w", err)
		}
		names = append(names, name)
	}
	return names, nil
}
