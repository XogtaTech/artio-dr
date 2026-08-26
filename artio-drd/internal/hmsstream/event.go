package hmsstream

import (
	"strings"
	"time"
)

type EventType string

const (
	EventCreateDatabase  EventType = "CREATE_DATABASE"
	EventAlterDatabase   EventType = "ALTER_DATABASE"
	EventDropDatabase    EventType = "DROP_DATABASE"
	EventCreateTable     EventType = "CREATE_TABLE"
	EventAlterTable      EventType = "ALTER_TABLE"
	EventDropTable       EventType = "DROP_TABLE"
	EventAddPartition    EventType = "ADD_PARTITION"
	EventAlterPartition  EventType = "ALTER_PARTITION"
	EventDropPartition   EventType = "DROP_PARTITION"
	EventCreateFunction  EventType = "CREATE_FUNCTION"
	EventDropFunction    EventType = "DROP_FUNCTION"
	EventCreateCatalog   EventType = "CREATE_CATALOG"
	EventAlterCatalog    EventType = "ALTER_CATALOG"
	EventDropCatalog     EventType = "DROP_CATALOG"
	EventCreateISchema   EventType = "CREATE_ISCHEMA"
	EventAlterISchema    EventType = "ALTER_ISCHEMA"
	EventDropISchema     EventType = "DROP_ISCHEMA"
	EventAddSchemaVer    EventType = "ADD_SCHEMA_VERSION"
	EventAlterSchemaVer  EventType = "ALTER_SCHEMA_VERSION"
	EventDropSchemaVer   EventType = "DROP_SCHEMA_VERSION"
	EventUpdateTableStat EventType = "UPDATE_TABLE_COLUMN_STAT"
	EventDeleteTableStat EventType = "DELETE_TABLE_COLUMN_STAT"
	EventUpdatePartStat  EventType = "UPDATE_PARTITION_COLUMN_STAT"
	EventDeletePartStat  EventType = "DELETE_PARTITION_COLUMN_STAT"
	EventAddPrimaryKey   EventType = "ADD_PRIMARYKEY"
	EventAddForeignKey   EventType = "ADD_FOREIGNKEY"
	EventAddUnique       EventType = "ADD_UNIQUECONSTRAINT"
	EventAddNotNull      EventType = "ADD_NOTNULLCONSTRAINT"
	EventAddDefault      EventType = "ADD_DEFAULTCONSTRAINT"
	EventAddCheck        EventType = "ADD_CHECKCONSTRAINT"
	EventDropConstraint  EventType = "DROP_CONSTRAINT"
	EventInsert          EventType = "INSERT"
	EventOpenTxn         EventType = "OPEN_TXN"
	EventCommitTxn       EventType = "COMMIT_TXN"
	EventAbortTxn        EventType = "ABORT_TXN"
	EventAllocWriteID    EventType = "ALLOC_WRITE_ID_EVENT"
	EventAcidWrite       EventType = "ACID_WRITE"
	EventBatchAcidWrite  EventType = "BATCH_ACID_WRITE"
	EventOther           EventType = "OTHER"
)

type Notification struct {
	EventID       int64
	EventType     string
	Database      string
	Table         string
	PartitionSpec string
	MessageBody   string
	MessageFormat string
	EventTime     time.Time
}

type Event struct {
	EventID       int64
	Type          EventType
	RawType       string
	Database      string
	Table         string
	PartitionSpec string
	MessageBody   string
	MessageFormat string
	Timestamp     time.Time
}

func Normalize(notification Notification) Event {
	return Event{
		EventID:       notification.EventID,
		Type:          parseType(notification.EventType),
		RawType:       notification.EventType,
		Database:      notification.Database,
		Table:         notification.Table,
		PartitionSpec: notification.PartitionSpec,
		MessageBody:   notification.MessageBody,
		MessageFormat: notification.MessageFormat,
		Timestamp:     notification.EventTime,
	}
}

// ScopePath renders the event's object in the synthetic /db/table/partition
// namespace the shared PathFilter tests against — the same form the Java
// engine's FilteringEventSinks produces, so one filter block scopes both the
// HDFS data plane and this metadata plane identically.
func (event Event) ScopePath() string {
	if event.Database == "" {
		return "/"
	}
	path := "/" + event.Database
	if event.Table == "" {
		return path
	}
	path += "/" + event.Table
	if event.PartitionSpec != "" {
		path += "/" + event.PartitionSpec
	}
	return path
}

func (event Event) CorrelationKey() string {
	if event.Database == "" || event.Table == "" {
		return ""
	}
	key := event.Database + "." + event.Table
	if event.PartitionSpec != "" {
		key += "/" + event.PartitionSpec
	}
	return key
}

func parseType(raw string) EventType {
	typeName := EventType(strings.ToUpper(strings.TrimSpace(raw)))
	switch typeName {
	case EventCreateDatabase, EventAlterDatabase, EventDropDatabase,
		EventCreateTable, EventAlterTable, EventDropTable,
		EventAddPartition, EventAlterPartition, EventDropPartition,
		EventCreateFunction, EventDropFunction,
		EventCreateCatalog, EventAlterCatalog, EventDropCatalog,
		EventCreateISchema, EventAlterISchema, EventDropISchema,
		EventAddSchemaVer, EventAlterSchemaVer, EventDropSchemaVer,
		EventUpdateTableStat, EventDeleteTableStat,
		EventUpdatePartStat, EventDeletePartStat,
		EventAddPrimaryKey, EventAddForeignKey, EventAddUnique,
		EventAddNotNull, EventAddDefault, EventAddCheck, EventDropConstraint,
		EventInsert, EventOpenTxn, EventCommitTxn, EventAbortTxn,
		EventAllocWriteID, EventAcidWrite, EventBatchAcidWrite:
		return typeName
	case "ALLOC_WRITE_ID":
		return EventAllocWriteID
	default:
		return EventOther
	}
}

func (event Event) Replayable() bool {
	switch event.Type {
	case EventInsert, EventOpenTxn, EventCommitTxn, EventAbortTxn,
		EventAllocWriteID, EventAcidWrite, EventBatchAcidWrite:
		return false
	default:
		return true
	}
}
