package hmsthrift

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
)

// fakeMetastore serves one canned reply per connection and captures the request
// it was sent, so both encode and decode directions are covered without a real
// metastore.
type fakeMetastore struct {
	listener net.Listener
	reply    func(method string, req *reader) []byte
	gotLast  int64
	gotMax   int32
}

func startFake(t *testing.T, reply func(string, *reader) []byte) *fakeMetastore {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fake := &fakeMetastore{listener: listener, reply: reply}
	go fake.serve()
	t.Cleanup(func() { _ = listener.Close() })
	return fake
}

func (f *fakeMetastore) addr() string { return f.listener.Addr().String() }

func (f *fakeMetastore) serve() {
	for {
		conn, err := f.listener.Accept()
		if err != nil {
			return
		}
		go func(c net.Conn) {
			defer c.Close()
			r := &reader{src: c}
			for {
				method, _, err := r.readMessageBegin()
				if err != nil {
					return
				}
				if _, err := c.Write(f.reply(method, r)); err != nil {
					return
				}
			}
		}(conn)
	}
}

// replyHeader starts a REPLY message for the given method.
func replyHeader(method string) *writer {
	w := &writer{}
	w.writeMessageBegin(method, messageReply, 1)
	return w
}

func TestGetNextNotificationsDecodesEvents(t *testing.T) {
	var seenLast int64
	var seenMax int32

	fake := startFake(t, func(method string, r *reader) []byte {
		// Decode get_next_notification_args to prove the request encoding.
		_, _, _ = r.readFieldBegin() // struct field 1: the request
		for {
			ft, id, err := r.readFieldBegin()
			if err != nil || ft == typeStop {
				break
			}
			switch id {
			case 1:
				seenLast, _ = r.readI64()
			case 2:
				seenMax, _ = r.readI32()
			default:
				_ = r.skipValue(ft)
			}
		}
		_, _, _ = r.readFieldBegin() // args stop

		w := replyHeader(method)
		w.writeFieldBegin(typeStruct, 0) // success
		w.writeFieldBegin(typeList, 1)   // events
		w.writeByte(typeStruct)
		w.writeI32(1)
		w.writeFieldBegin(typeI64, 1)
		w.writeI64(42)
		w.writeFieldBegin(typeI32, 2)
		w.writeI32(1700000000)
		w.writeFieldBegin(typeString, 3)
		w.writeString("CREATE_TABLE")
		w.writeFieldBegin(typeString, 4)
		w.writeString("sales")
		w.writeFieldBegin(typeString, 5)
		w.writeString("orders")
		w.writeFieldBegin(typeString, 6)
		w.writeString(`{"body":true}`)
		w.writeFieldBegin(typeString, 7)
		w.writeString("json-0.2")
		// A field this client does not model must not desynchronise the stream.
		w.writeFieldBegin(typeI32, 99)
		w.writeI32(7)
		w.writeFieldStop() // end event
		w.writeFieldStop() // end response
		w.writeFieldStop() // end result
		return w.buf
	})

	client := NewClient("thrift://"+fake.addr(), 5*time.Second)
	defer client.Close()

	events, err := client.GetNextNotifications(context.Background(), 41, 500)
	if err != nil {
		t.Fatalf("GetNextNotifications: %v", err)
	}
	if seenLast != 41 || seenMax != 500 {
		t.Fatalf("request encoded lastEvent=%d maxEvents=%d, want 41/500", seenLast, seenMax)
	}
	if len(events) != 1 {
		t.Fatalf("got %d events, want 1", len(events))
	}
	e := events[0]
	if e.EventID != 42 || e.EventType != "CREATE_TABLE" || e.Database != "sales" ||
		e.Table != "orders" || e.MessageBody != `{"body":true}` || e.MessageFormat != "json-0.2" {
		t.Fatalf("decoded unexpected event: %+v", e)
	}
	if e.EventTime.Unix() != 1700000000 {
		t.Fatalf("event time = %s", e.EventTime)
	}
}

func TestCurrentNotificationEventID(t *testing.T) {
	fake := startFake(t, func(method string, r *reader) []byte {
		_, _, _ = r.readFieldBegin() // empty args
		w := replyHeader(method)
		w.writeFieldBegin(typeStruct, 0)
		w.writeFieldBegin(typeI64, 1)
		w.writeI64(9137)
		w.writeFieldStop()
		w.writeFieldStop()
		return w.buf
	})

	client := NewClient(fake.addr(), 5*time.Second)
	defer client.Close()

	id, err := client.CurrentNotificationEventID(context.Background())
	if err != nil {
		t.Fatalf("CurrentNotificationEventID: %v", err)
	}
	if id != 9137 {
		t.Fatalf("got %d, want 9137", id)
	}
}

func TestApplicationExceptionIsReported(t *testing.T) {
	// This is the shape the metastore returns when the notification API is
	// guarded by hive.metastore.event.db.notification.api.auth — it must surface
	// as an error rather than an empty batch, which would look like "caught up".
	fake := startFake(t, func(method string, r *reader) []byte {
		_, _, _ = r.readFieldBegin()
		w := &writer{}
		w.writeMessageBegin(method, messageException, 1)
		w.writeFieldBegin(typeString, 1)
		w.writeString("User hive is not allowed to perform this API call")
		w.writeFieldBegin(typeI32, 2)
		w.writeI32(6)
		w.writeFieldStop()
		return w.buf
	})

	client := NewClient(fake.addr(), 5*time.Second)
	defer client.Close()

	_, err := client.GetNextNotifications(context.Background(), 0, 10)
	if err == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("error did not carry the server message: %v", err)
	}
}

func TestDeclaredExceptionIsReported(t *testing.T) {
	// A MetaException arrives as a non-zero result field, not as a TApplicationException.
	fake := startFake(t, func(method string, r *reader) []byte {
		_, _, _ = r.readFieldBegin()
		w := replyHeader(method)
		w.writeFieldBegin(typeStruct, 1) // exception field
		w.writeFieldBegin(typeString, 1)
		w.writeString("metastore is down")
		w.writeFieldStop()
		w.writeFieldStop()
		return w.buf
	})

	client := NewClient(fake.addr(), 5*time.Second)
	defer client.Close()

	if _, err := client.GetNextNotifications(context.Background(), 0, 10); err == nil ||
		!strings.Contains(err.Error(), "metastore is down") {
		t.Fatalf("expected the declared exception message, got %v", err)
	}
}

func TestDialFailureIsSurfaced(t *testing.T) {
	client := NewClient("127.0.0.1:1", 200*time.Millisecond)
	defer client.Close()
	_, err := client.CurrentNotificationEventID(context.Background())
	if err == nil {
		t.Fatal("expected a dial error")
	}
}

func TestImplausibleLengthIsRejected(t *testing.T) {
	// A corrupt or misframed response must not drive an unbounded allocation.
	r := &reader{src: strings.NewReader("")}
	if _, err := r.readFull(1 << 30); err == nil {
		t.Fatal("expected oversized read to be refused")
	}
	if _, err := r.readFull(-1); err == nil {
		t.Fatal("expected negative length to be refused")
	}
}

func TestNonStrictHeaderRejected(t *testing.T) {
	// A framed transport would present a positive leading word; say so clearly
	// rather than misparsing it.
	w := &writer{}
	w.writeI32(16) // positive: looks like a frame size
	r := &reader{src: strings.NewReader(string(w.buf))}
	_, _, err := r.readMessageBegin()
	if err == nil || !strings.Contains(err.Error(), "framed transport") {
		t.Fatalf("expected a framed-transport hint, got %v", err)
	}
}

func TestSkipValueHandlesNestedContainers(t *testing.T) {
	w := &writer{}
	w.writeByte(typeString) // map<string, list<i64>>
	w.writeByte(typeList)
	w.writeI32(1)
	w.writeString("k")
	w.writeByte(typeI64)
	w.writeI32(2)
	w.writeI64(1)
	w.writeI64(2)
	w.writeI32(0xdead) // trailing sentinel must remain readable

	r := &reader{src: strings.NewReader(string(w.buf))}
	if err := r.skipValue(typeMap); err != nil {
		t.Fatalf("skipValue: %v", err)
	}
	rest, err := r.readI32()
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read after skip: %v", err)
	}
	if rest != 0xdead {
		t.Fatalf("skip consumed too much: next word = %#x", rest)
	}
}

func TestDeclaredExceptionsMapToIdempotencySentinels(t *testing.T) {
	cases := []struct {
		message  string
		sentinel error
	}{
		{
			message:  "AlreadyExistsException(message=Database sales already exists)",
			sentinel: hmsstream.ErrAlreadyExists,
		},
		{
			message:  "org.apache.hadoop.hive.metastore.AlreadyExistsException: Table orders already exists",
			sentinel: hmsstream.ErrAlreadyExists,
		},
		{
			message:  "NoSuchObjectException(message=sales.orders table not found)",
			sentinel: hmsstream.ErrNoSuchObject,
		},
	}
	for _, testCase := range cases {
		fake := startFake(t, func(method string, r *reader) []byte {
			_, _, _ = r.readFieldBegin()
			w := replyHeader(method)
			w.writeFieldBegin(typeStruct, 1) // exception field
			w.writeFieldBegin(typeString, 1)
			w.writeString(testCase.message)
			w.writeFieldStop()
			w.writeFieldStop()
			return w.buf
		})
		client := NewClient(fake.addr(), 5*time.Second)

		_, err := client.GetNextNotifications(context.Background(), 0, 10)
		client.Close()
		if !errors.Is(err, testCase.sentinel) {
			t.Fatalf("message %q: got %v, want sentinel %v", testCase.message, err, testCase.sentinel)
		}
	}
}

// A plain MetaException must stay unclassified so the sink treats it as a real
// failure instead of swallowing it as already-applied replay.
func TestUnrecognisedExceptionStaysUnclassified(t *testing.T) {
	fake := startFake(t, func(method string, r *reader) []byte {
		_, _, _ = r.readFieldBegin()
		w := replyHeader(method)
		w.writeFieldBegin(typeStruct, 1)
		w.writeFieldBegin(typeString, 1)
		w.writeString("MetaException(message=metastore storage is unavailable)")
		w.writeFieldStop()
		w.writeFieldStop()
		return w.buf
	})
	client := NewClient(fake.addr(), 5*time.Second)
	defer client.Close()

	_, err := client.GetNextNotifications(context.Background(), 0, 10)
	if errors.Is(err, hmsstream.ErrAlreadyExists) || errors.Is(err, hmsstream.ErrNoSuchObject) {
		t.Fatalf("MetaException was misclassified as idempotent: %v", err)
	}
	if err == nil || !strings.Contains(err.Error(), "storage is unavailable") {
		t.Fatalf("expected the raw exception message, got %v", err)
	}
}

// A live metastore sends the bare sentence, not the class name. Matching only
// "AlreadyExistsException" left a daemon retrying event 1 forever: the replay
// had already succeeded, the sink could not tell, and the poller never
// checkpointed past it.
func TestBareAlreadyExistsSentenceIsClassified(t *testing.T) {
	for _, message := range []string{
		"Database sales already exists",
		"Table hive.sales.orders_tbl already exists",
		"AlreadyExistsException(message=Database sales already exists)",
	} {
		if err := classifyMetastoreException(1, message); !errors.Is(err, hmsstream.ErrAlreadyExists) {
			t.Fatalf("%q was not classified as already-exists: %v", message, err)
		}
	}
}

func TestBareMissingObjectSentenceIsClassified(t *testing.T) {
	for _, message := range []string{
		"Partition does not exist",
		"NoSuchObjectException(message=sales.orders_tbl)",
	} {
		if err := classifyMetastoreException(2, message); !errors.Is(err, hmsstream.ErrNoSuchObject) {
			t.Fatalf("%q was not classified as no-such-object: %v", message, err)
		}
	}
}

// Anything else stays a hard failure: swallowing an unknown metastore error
// would checkpoint past an event that never applied.
func TestOtherMetastoreExceptionsStayFatal(t *testing.T) {
	err := classifyMetastoreException(3, "MetaException(message=connection reset)")
	if errors.Is(err, hmsstream.ErrAlreadyExists) || errors.Is(err, hmsstream.ErrNoSuchObject) {
		t.Fatalf("an unrelated exception was classified as benign: %v", err)
	}
}
