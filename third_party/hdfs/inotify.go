package hdfs

import (
	"errors"
	"fmt"
	"time"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// InotifyEvent is one serialized HDFS inotify event.
type InotifyEvent struct {
	Type     int32
	Contents []byte
}

type InotifyEventKind string

const (
	InotifyEventCreate   InotifyEventKind = "CREATE"
	InotifyEventClose    InotifyEventKind = "CLOSE"
	InotifyEventAppend   InotifyEventKind = "APPEND"
	InotifyEventRename   InotifyEventKind = "RENAME"
	InotifyEventMetadata InotifyEventKind = "METADATA"
	InotifyEventUnlink   InotifyEventKind = "UNLINK"
	InotifyEventTruncate InotifyEventKind = "TRUNCATE"
	InotifyEventUnknown  InotifyEventKind = "UNKNOWN"
)

type InotifyINodeKind string

const (
	InotifyINodeFile      InotifyINodeKind = "FILE"
	InotifyINodeDirectory InotifyINodeKind = "DIRECTORY"
	InotifyINodeSymlink   InotifyINodeKind = "SYMLINK"
	InotifyINodeUnknown   InotifyINodeKind = "UNKNOWN"
)

// DecodedInotifyEvent is the stable public subset of Hadoop's type-specific
// inotify payloads needed by replication clients.
type DecodedInotifyEvent struct {
	Kind      InotifyEventKind
	INodeKind InotifyINodeKind
	Path      string
	DestPath  string
	FileSize  int64
	Timestamp time.Time
}

func DecodeInotifyEvent(event InotifyEvent) (DecodedInotifyEvent, error) {
	decoded := DecodedInotifyEvent{FileSize: -1, INodeKind: InotifyINodeUnknown}
	switch hdfs.EventType(event.Type) {
	case hdfs.EventType_EVENT_CREATE:
		payload := &hdfs.CreateEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode CREATE inotify event: %w", err)
		}
		decoded.Kind = InotifyEventCreate
		decoded.Path = payload.GetPath()
		decoded.Timestamp = millisTimestamp(payload.GetCtime())
		switch payload.GetType() {
		case hdfs.INodeType_I_TYPE_FILE:
			decoded.INodeKind = InotifyINodeFile
		case hdfs.INodeType_I_TYPE_DIRECTORY:
			decoded.INodeKind = InotifyINodeDirectory
		case hdfs.INodeType_I_TYPE_SYMLINK:
			decoded.INodeKind = InotifyINodeSymlink
		}
	case hdfs.EventType_EVENT_CLOSE:
		payload := &hdfs.CloseEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode CLOSE inotify event: %w", err)
		}
		decoded.Kind = InotifyEventClose
		decoded.Path = payload.GetPath()
		decoded.FileSize = payload.GetFileSize()
		decoded.Timestamp = millisTimestamp(payload.GetTimestamp())
	case hdfs.EventType_EVENT_APPEND:
		payload := &hdfs.AppendEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode APPEND inotify event: %w", err)
		}
		decoded.Kind = InotifyEventAppend
		decoded.Path = payload.GetPath()
	case hdfs.EventType_EVENT_RENAME:
		payload := &hdfs.RenameEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode RENAME inotify event: %w", err)
		}
		decoded.Kind = InotifyEventRename
		decoded.Path = payload.GetSrcPath()
		decoded.DestPath = payload.GetDestPath()
		decoded.Timestamp = millisTimestamp(payload.GetTimestamp())
	case hdfs.EventType_EVENT_METADATA:
		payload := &hdfs.MetadataUpdateEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode METADATA inotify event: %w", err)
		}
		decoded.Kind = InotifyEventMetadata
		decoded.Path = payload.GetPath()
		decoded.Timestamp = millisTimestamp(payload.GetMtime())
	case hdfs.EventType_EVENT_UNLINK:
		payload := &hdfs.UnlinkEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode UNLINK inotify event: %w", err)
		}
		decoded.Kind = InotifyEventUnlink
		decoded.Path = payload.GetPath()
		decoded.Timestamp = millisTimestamp(payload.GetTimestamp())
	case hdfs.EventType_EVENT_TRUNCATE:
		payload := &hdfs.TruncateEventProto{}
		if err := proto.Unmarshal(event.Contents, payload); err != nil {
			return decoded, fmt.Errorf("decode TRUNCATE inotify event: %w", err)
		}
		decoded.Kind = InotifyEventTruncate
		decoded.Path = payload.GetPath()
		decoded.FileSize = payload.GetFileSize()
		decoded.Timestamp = millisTimestamp(payload.GetTimestamp())
	default:
		decoded.Kind = InotifyEventUnknown
	}
	if decoded.Kind != InotifyEventUnknown && decoded.Path == "" {
		return decoded, fmt.Errorf("decoded %s inotify event has no path", decoded.Kind)
	}
	if decoded.Kind == InotifyEventRename && decoded.DestPath == "" {
		return decoded, errors.New("decoded RENAME inotify event has no destination path")
	}
	return decoded, nil
}

func millisTimestamp(value int64) time.Time {
	if value == 0 {
		return time.Time{}
	}
	return time.UnixMilli(value).UTC()
}

// InotifyEventBatch contains all events emitted by one edit-log transaction.
type InotifyEventBatch struct {
	TxID   int64
	Events []InotifyEvent
}

// InotifyEdits is one getEditsFromTxid response from the NameNode.
type InotifyEdits struct {
	Batches   []InotifyEventBatch
	FirstTxID int64
	LastTxID  int64
	SyncTxID  int64
}

// GetEditsFromTxID returns retained edit-log events beginning at txID. The RPC
// uses the client's existing NameNode connection, including Kerberos/SASL and
// HA failover behavior.
func (c *Client) GetEditsFromTxID(txID int64) (*InotifyEdits, error) {
	req := &hdfs.GetEditsFromTxidRequestProto{Txid: proto.Int64(txID)}
	resp := &hdfs.GetEditsFromTxidResponseProto{}
	if err := c.namenode.Execute("getEditsFromTxid", req, resp); err != nil {
		return nil, interpretException(err)
	}

	list := resp.GetEventsList()
	return convertInotifyEdits(list)
}

func convertInotifyEdits(list *hdfs.EventsListProto) (*InotifyEdits, error) {
	if list == nil {
		return nil, fmt.Errorf("getEditsFromTxid returned no events list")
	}
	if len(list.GetEvents()) != 0 {
		return nil, fmt.Errorf("getEditsFromTxid returned unsupported legacy event encoding")
	}

	edits := &InotifyEdits{
		FirstTxID: list.GetFirstTxid(),
		LastTxID:  list.GetLastTxid(),
		SyncTxID:  list.GetSyncTxid(),
		Batches:   make([]InotifyEventBatch, 0, len(list.GetBatch())),
	}
	for _, rawBatch := range list.GetBatch() {
		batch := InotifyEventBatch{
			TxID:   rawBatch.GetTxid(),
			Events: make([]InotifyEvent, 0, len(rawBatch.GetEvents())),
		}
		if batch.TxID != -1 && (batch.TxID < edits.FirstTxID || batch.TxID > edits.LastTxID) {
			return nil, fmt.Errorf("getEditsFromTxid returned txid %d outside [%d, %d]", batch.TxID, edits.FirstTxID, edits.LastTxID)
		}
		for _, rawEvent := range rawBatch.GetEvents() {
			batch.Events = append(batch.Events, InotifyEvent{
				Type:     int32(rawEvent.GetType()),
				Contents: append([]byte(nil), rawEvent.GetContents()...),
			})
		}
		edits.Batches = append(edits.Batches, batch)
	}
	return edits, nil
}
