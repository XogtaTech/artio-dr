package hmsthrift

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
)

// Client tails a Hive Metastore's notification log over Thrift.
//
// It satisfies hmsstream.Source. One connection is held and reused across
// polls; any protocol or transport error drops it so the next call reconnects,
// because a half-read response leaves the stream unusable and there is no way
// to resynchronise a binary protocol mid-struct.
type Client struct {
	addr    string
	timeout time.Duration

	// When kerberos is set, every new connection runs a GSSAPI/TSasl
	// negotiation first and all Thrift traffic rides length-framed messages.
	kerberos *krbclient.Client
	spn      string

	mu   sync.Mutex
	conn net.Conn
	seq  int32
}

// NewClient accepts a bare host:port or a thrift:// URI, matching what the
// config carries for primary.hms.
func NewClient(endpoint string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &Client{addr: normalizeAddr(endpoint), timeout: timeout}
}

func normalizeAddr(endpoint string) string {
	addr := strings.TrimSpace(endpoint)
	addr = strings.TrimPrefix(addr, "thrift://")
	return strings.TrimSuffix(addr, "/")
}

func (client *Client) Close() error {
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.dropLocked()
}

func (client *Client) dropLocked() error {
	if client.conn == nil {
		return nil
	}
	err := client.conn.Close()
	client.conn = nil
	return err
}

func (client *Client) connLocked(ctx context.Context) (net.Conn, error) {
	if client.conn != nil {
		return client.conn, nil
	}
	dialer := net.Dialer{Timeout: client.timeout}
	conn, err := dialer.DialContext(ctx, "tcp", client.addr)
	if err != nil {
		return nil, fmt.Errorf("hmsthrift: dial %s: %w", client.addr, err)
	}
	if client.kerberos != nil {
		host := client.addr
		if h, _, err := net.SplitHostPort(client.addr); err == nil && h != "" {
			host = h
		}
		framed, err := saslGSSAPIHandshake(
			conn, "GSSAPI", kerberosInitToken(client.kerberos, client.spn, host))
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = framed
	}
	client.conn = conn
	return conn, nil
}

// call writes one request and hands the caller a reader positioned at the
// result struct. Any error invalidates the connection.
func (client *Client) call(ctx context.Context, method string, args func(*writer)) (*reader, error) {
	conn, err := client.connLocked(ctx)
	if err != nil {
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(client.timeout))
	}

	client.seq++
	w := &writer{}
	w.writeMessageBegin(method, messageCall, client.seq)
	args(w)
	if _, err := conn.Write(w.buf); err != nil {
		_ = client.dropLocked()
		return nil, fmt.Errorf("hmsthrift: write %s: %w", method, err)
	}
	if framer, ok := conn.(interface{ Flush() error }); ok {
		if err := framer.Flush(); err != nil {
			_ = client.dropLocked()
			return nil, fmt.Errorf("hmsthrift: flush %s: %w", method, err)
		}
	}

	if debugSASL() {
		fmt.Fprintf(os.Stderr, "artio-sasl: %s awaiting reply\n", method)
	}
	r := &reader{src: conn}
	name, messageType, err := r.readMessageBegin()
	if err != nil {
		_ = client.dropLocked()
		return nil, fmt.Errorf("hmsthrift: read %s: %w", method, err)
	}
	if debugSASL() {
		fmt.Fprintf(os.Stderr, "artio-sasl: %s reply type=%d name=%s\n", method, messageType, name)
	}
	if messageType == messageException {
		err := r.readApplicationException()
		_ = client.dropLocked()
		return nil, err
	}
	if messageType != messageReply || name != method {
		_ = client.dropLocked()
		return nil, fmt.Errorf("%w: expected reply to %s, got %s", errProtocol, method, name)
	}
	return r, nil
}

// CurrentNotificationEventID returns the newest event id the metastore holds.
// Used to position a first-time reader at the tail instead of replaying the
// whole retained log.
func (client *Client) CurrentNotificationEventID(ctx context.Context) (int64, error) {
	client.mu.Lock()
	defer client.mu.Unlock()

	r, err := client.call(ctx, "get_current_notificationEventId", func(w *writer) {
		w.writeFieldStop() // no arguments
	})
	if err != nil {
		return 0, err
	}

	var eventID int64
	err = client.readResult(r, func(res *reader, fieldType byte) error {
		if fieldType != typeStruct {
			return fmt.Errorf("%w: success field is type %d", errProtocol, fieldType)
		}
		// CurrentNotificationEventId { 1: required i64 eventId }
		for {
			fieldType, id, err := res.readFieldBegin()
			if err != nil {
				return err
			}
			if fieldType == typeStop {
				return nil
			}
			if id == 1 && fieldType == typeI64 {
				if eventID, err = res.readI64(); err != nil {
					return err
				}
				continue
			}
			if err := res.skipValue(fieldType); err != nil {
				return err
			}
		}
	})
	if err != nil {
		_ = client.dropLocked()
		return 0, err
	}
	return eventID, nil
}

// GetNextNotifications returns up to maxEvents notifications after lastEvent,
// satisfying hmsstream.Source.
func (client *Client) GetNextNotifications(ctx context.Context, lastEvent int64, maxEvents int) ([]hmsstream.Notification, error) {
	client.mu.Lock()
	defer client.mu.Unlock()

	r, err := client.call(ctx, "get_next_notification", func(w *writer) {
		// get_next_notification_args { 1: NotificationEventRequest rqst }
		w.writeFieldBegin(typeStruct, 1)
		w.writeFieldBegin(typeI64, 1) // lastEvent
		w.writeI64(lastEvent)
		if maxEvents > 0 {
			w.writeFieldBegin(typeI32, 2) // maxEvents
			w.writeI32(int32(maxEvents))  // #nosec G115 -- maxEvents is the configured HMS batch size, validated to 1..10000 at config load
		}
		w.writeFieldStop() // end request
		w.writeFieldStop() // end args
	})
	if err != nil {
		return nil, err
	}

	var notifications []hmsstream.Notification
	err = client.readResult(r, func(res *reader, fieldType byte) error {
		if fieldType != typeStruct {
			return fmt.Errorf("%w: success field is type %d", errProtocol, fieldType)
		}
		// NotificationEventResponse { 1: required list<NotificationEvent> events }
		//
		// This callback MUST run to the success struct's own STOP. Returning
		// right after the list leaves that STOP byte unread inside the frame
		// buffer; readResult then treats it as the result-level STOP and the
		// true result STOP survives as a leftover — which the next RPC's
		// readMessageBegin parses as an old-style name length. First call
		// works, every later call times out. (This exact bug shipped.)
		for {
			fieldType, id, err := res.readFieldBegin()
			if err != nil {
				return err
			}
			if fieldType == typeStop {
				return nil
			}
			if id == 1 && fieldType == typeList {
				notifications, err = readNotificationList(res)
				if err != nil {
					return err
				}
				continue
			}
			if err := res.skipValue(fieldType); err != nil {
				return err
			}
		}
	})
	if err != nil {
		_ = client.dropLocked()
		return nil, err
	}
	return notifications, nil
}

// readResult walks the method result struct. Field 0 is the return value;
// anything else is a declared exception, which is reported rather than skipped
// so a MetaException does not read as an empty batch.
//
// The success field's type is handed to the callback rather than asserted
// here. Not every metastore write returns a struct — add_partitions answers
// with the i32 count of partitions added — and a decoder that insists on one
// rejects a perfectly good reply.
func (client *Client) readResult(r *reader, success func(*reader, byte) error) error {
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil {
			return err
		}
		if fieldType == typeStop {
			return nil
		}
		if id == 0 {
			if err := success(r, fieldType); err != nil {
				return err
			}
			continue
		}
		message, err := readExceptionMessage(r, fieldType)
		if err != nil {
			return err
		}
		// Consume the rest of the result struct before returning.
		//
		// A declared exception is a normal reply, not a broken stream, so the
		// decoder should leave the connection positioned after it. Every caller
		// today happens to drop the connection on error, which hides a desync —
		// but that makes correctness a convention rather than a property of the
		// decoder, and the framing bug above got in exactly that way.
		if err := drainStruct(r); err != nil {
			return err
		}
		return classifyMetastoreException(id, message)
	}
}

// drainStruct consumes fields up to and including a struct's STOP, leaving the
// stream at the first byte after it.
func drainStruct(r *reader) error {
	for {
		fieldType, _, err := r.readFieldBegin()
		if err != nil {
			return err
		}
		if fieldType == typeStop {
			return nil
		}
		if err := r.skipValue(fieldType); err != nil {
			return err
		}
	}
}

// classifyMetastoreException maps Hive's declared exception classes onto the
// sentinel errors the metadata sink swallows for at-least-once replay.
//
// Without this, re-applying a create after a crash between apply and
// checkpoint fails loudly, the poller never checkpoints, and it retries the
// same event forever.
//
// The class name is matched when Hive supplies it — some paths format the text
// as "AlreadyExistsException(message=...)" — but a real metastore often sends
// the bare sentence instead: "Database sales already exists". Matching only
// the class name is what wedged a live daemon, so the sentence is matched too.
//
// The looser match can misread a MetaException whose text happens to contain
// one of these phrases. That trade is deliberate: the cost of a false positive
// is one skipped event, and the cost of a false negative is a daemon that
// never advances again.
func classifyMetastoreException(field int16, message string) error {
	base := fmt.Errorf("hmsthrift: metastore exception (field %d): %s", field, message)
	lower := strings.ToLower(message)
	switch {
	case strings.Contains(message, "AlreadyExistsException"),
		strings.Contains(lower, "already exists"):
		return fmt.Errorf("%w: %v", hmsstream.ErrAlreadyExists, base)
	case strings.Contains(message, "NoSuchObjectException"),
		strings.Contains(lower, "does not exist"),
		strings.Contains(lower, "no such table"),
		strings.Contains(lower, "no such database"):
		return fmt.Errorf("%w: %v", hmsstream.ErrNoSuchObject, base)
	}
	return base
}

func readExceptionMessage(r *reader, fieldType byte) (string, error) {
	if fieldType != typeStruct {
		return "unspecified", r.skipValue(fieldType)
	}
	message := "unspecified"
	for {
		ft, id, err := r.readFieldBegin()
		if err != nil {
			return message, err
		}
		if ft == typeStop {
			return message, nil
		}
		if id == 1 && ft == typeString {
			if message, err = r.readString(); err != nil {
				return message, err
			}
			continue
		}
		if err := r.skipValue(ft); err != nil {
			return message, err
		}
	}
}

func readNotificationList(r *reader) ([]hmsstream.Notification, error) {
	elemType, err := r.readByte()
	if err != nil {
		return nil, err
	}
	size, err := r.readI32()
	if err != nil {
		return nil, err
	}
	if elemType != typeStruct {
		for i := int32(0); i < size; i++ {
			if err := r.skipValue(elemType); err != nil {
				return nil, err
			}
		}
		return nil, fmt.Errorf("%w: notification list holds type %d", errProtocol, elemType)
	}

	out := make([]hmsstream.Notification, 0, size)
	for i := int32(0); i < size; i++ {
		notification, err := readNotification(r)
		if err != nil {
			return nil, err
		}
		out = append(out, notification)
	}
	return out, nil
}

// readNotification decodes one NotificationEvent:
//
//	1: i64 eventId, 2: i32 eventTime, 3: string eventType,
//	4: string dbName, 5: string tableName, 6: string message,
//	7: string messageFormat
//
// Hive 3.1 carries no partition field; partition identity lives in the message
// body and is parsed downstream.
func readNotification(r *reader) (hmsstream.Notification, error) {
	var notification hmsstream.Notification
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil {
			return notification, err
		}
		if fieldType == typeStop {
			return notification, nil
		}
		switch {
		case id == 1 && fieldType == typeI64:
			notification.EventID, err = r.readI64()
		case id == 2 && fieldType == typeI32:
			var seconds int32
			if seconds, err = r.readI32(); err == nil {
				notification.EventTime = time.Unix(int64(seconds), 0).UTC()
			}
		case id == 3 && fieldType == typeString:
			notification.EventType, err = r.readString()
		case id == 4 && fieldType == typeString:
			notification.Database, err = r.readString()
		case id == 5 && fieldType == typeString:
			notification.Table, err = r.readString()
		case id == 6 && fieldType == typeString:
			notification.MessageBody, err = r.readString()
		case id == 7 && fieldType == typeString:
			notification.MessageFormat, err = r.readString()
		default:
			err = r.skipValue(fieldType)
		}
		if err != nil {
			return notification, err
		}
	}
}
