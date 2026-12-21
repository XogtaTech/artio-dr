package zkstate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-zookeeper/zk"
)

const (
	electionPath  = "election"
	watermarkPath = "watermarks"
)

type Watermarks struct {
	LastHDFSTxID   int64     `json:"lastHdfsTxId"`
	LastHMSEventID int64     `json:"lastHmsEventId"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

func (watermarks Watermarks) WithHDFS(txID int64, updatedAt time.Time) Watermarks {
	watermarks.LastHDFSTxID = txID
	watermarks.UpdatedAt = updatedAt
	return watermarks
}

func (watermarks Watermarks) WithHMS(eventID int64, updatedAt time.Time) Watermarks {
	watermarks.LastHMSEventID = eventID
	watermarks.UpdatedAt = updatedAt
	return watermarks
}

type Client struct {
	connection    *zk.Conn
	namespace     string
	watermarkMu   sync.Mutex
	candidatePath string
	connected     atomic.Bool
	role          atomic.Value
	done          chan struct{}
	lost          chan struct{}
	lostOnce      atomic.Bool
	acl           []zk.ACL
	authenticated bool
}

// Insecure reports that this session authenticated to ZooKeeper with nothing,
// so every node it creates is world-writable. The caller decides what to do
// about it — refuse to start, or say so once at startup — but it can no
// longer be true without anyone being able to tell.
func (c *Client) Insecure() bool { return !c.authenticated }

// Connect joins the ensemble and the leader election.
//
// digestAuth is an optional "user:password" credential: when set, the session
// authenticates with ZooKeeper's digest scheme and every node this client
// creates — election candidates, watermarks — carries a digest ACL instead of
// world-read-all. Watermarks name transaction ids and event ids; leaving them
// writable by any principal that can reach the ensemble lets anyone rewrite
// the replication checkpoint, so secured deployments should always set this.
func Connect(ctx context.Context, servers, namespace string, sessionTimeout, connectionTimeout time.Duration, digestAuth ...string) (*Client, error) {
	return connect(ctx, true, servers, namespace, sessionTimeout, connectionTimeout, digestAuth...)
}

// Open connects to the ensemble WITHOUT joining the leader election. It is for
// operator commands — recording an attestation, a waiver or a reconciliation
// result — that read and write state beside a running daemon and must never
// be able to take leadership from it, even for the few seconds they run. The
// session authenticates and creates nodes exactly as Connect does; Role stays
// PASSIVE.
func Open(ctx context.Context, servers, namespace string, sessionTimeout, connectionTimeout time.Duration, digestAuth ...string) (*Client, error) {
	return connect(ctx, false, servers, namespace, sessionTimeout, connectionTimeout, digestAuth...)
}

func connect(ctx context.Context, elect bool, servers, namespace string, sessionTimeout, connectionTimeout time.Duration, digestAuth ...string) (*Client, error) {
	serverList := splitServers(servers)
	if len(serverList) == 0 {
		return nil, errors.New("ZooKeeper server list is empty")
	}
	client := &Client{
		// World-writable, and deliberately visible: without a credential any
		// principal that can reach the ensemble can rewrite the replication
		// watermark. Unauthenticated is a legitimate choice on a closed
		// network and a bad one anywhere else, so the client records which it
		// got and Insecure reports it rather than leaving it to a reader of
		// this file.
		acl: zk.WorldACL(zk.PermAll),
	}
	if len(digestAuth) > 0 && strings.TrimSpace(digestAuth[0]) != "" {
		user, password, found := strings.Cut(digestAuth[0], ":")
		if !found || user == "" {
			return nil, errors.New("ZooKeeper digestAuth must be user:password")
		}
		client.acl = zk.DigestACL(zk.PermAll, user, password)
		client.authenticated = true
	}
	var connection *zk.Conn
	var events <-chan zk.Event
	var err error
	if elect {
		connection, events, err = zk.Connect(serverList, sessionTimeout)
	} else {
		// An operator command reports its own outcome; the library's
		// connection chatter would bury it.
		connection, events, err = zk.Connect(serverList, sessionTimeout, zk.WithLogger(quietLogger{}))
	}
	if err != nil {
		return nil, fmt.Errorf("connect to ZooKeeper: %w", err)
	}
	client.connection = connection
	client.namespace = cleanNamespace(namespace)
	client.done = make(chan struct{})
	client.lost = make(chan struct{})

	if len(digestAuth) > 0 && strings.TrimSpace(digestAuth[0]) != "" {
		if err := connection.AddAuth("digest", []byte(digestAuth[0])); err != nil {
			connection.Close()
			return nil, fmt.Errorf("ZooKeeper digest auth: %w", err)
		}
	}
	client.role.Store("PASSIVE")

	timer := time.NewTimer(connectionTimeout)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			connection.Close()
			return nil, ctx.Err()
		case <-timer.C:
			connection.Close()
			return nil, errors.New("timed out connecting to ZooKeeper")
		case event, ok := <-events:
			if !ok {
				connection.Close()
				return nil, errors.New("ZooKeeper event stream closed during connection")
			}
			if event.State == zk.StateHasSession {
				client.connected.Store(true)
				if !elect {
					go client.monitorSession(events)
					return client, nil
				}
				if err := client.joinElection(); err != nil {
					connection.Close()
					return nil, err
				}
				go client.monitorSession(events)
				go client.monitorElection()
				return client, nil
			}
		}
	}
}

type quietLogger struct{}

func (quietLogger) Printf(string, ...any) {}

func (client *Client) Connected() bool { return client.connected.Load() }

func (client *Client) Role() string {
	role, _ := client.role.Load().(string)
	return role
}

func (client *Client) Lost() <-chan struct{} { return client.lost }

func (client *Client) ReadWatermarks() (Watermarks, error) {
	client.watermarkMu.Lock()
	defer client.watermarkMu.Unlock()
	return client.readWatermarks()
}

func (client *Client) readWatermarks() (Watermarks, error) {
	payload, _, err := client.connection.Get(client.fullPath(watermarkPath))
	if errors.Is(err, zk.ErrNoNode) {
		return Watermarks{LastHDFSTxID: -1, LastHMSEventID: -1, UpdatedAt: time.Unix(0, 0).UTC()}, nil
	}
	if err != nil {
		return Watermarks{}, fmt.Errorf("read ZooKeeper watermarks: %w", err)
	}
	watermarks, err := DecodeWatermarks(payload)
	if err != nil {
		return Watermarks{}, fmt.Errorf("decode ZooKeeper watermarks: %w", err)
	}
	return watermarks, nil
}

// DecodeWatermarks reads the stored watermarks strictly: every field must be
// present, no other key is allowed, and nothing may follow the document. A
// missing position read as zero would silently move the stream's resume
// point, so a record in any other shape is refused.
func DecodeWatermarks(payload []byte) (Watermarks, error) {
	var stored struct {
		LastHDFSTxID   *int64     `json:"lastHdfsTxId"`
		LastHMSEventID *int64     `json:"lastHmsEventId"`
		UpdatedAt      *time.Time `json:"updatedAt"`
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&stored); err != nil {
		return Watermarks{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return Watermarks{}, errors.New("unexpected data after the watermarks")
	}
	var missing []string
	if stored.LastHDFSTxID == nil {
		missing = append(missing, "lastHdfsTxId")
	}
	if stored.LastHMSEventID == nil {
		missing = append(missing, "lastHmsEventId")
	}
	if stored.UpdatedAt == nil {
		missing = append(missing, "updatedAt")
	}
	if len(missing) > 0 {
		return Watermarks{}, fmt.Errorf("watermarks lack %s", strings.Join(missing, ", "))
	}
	return Watermarks{LastHDFSTxID: *stored.LastHDFSTxID, LastHMSEventID: *stored.LastHMSEventID,
		UpdatedAt: *stored.UpdatedAt}, nil
}

func (client *Client) WriteWatermarks(watermarks Watermarks) error {
	client.watermarkMu.Lock()
	defer client.watermarkMu.Unlock()
	return client.writeWatermarks(watermarks)
}

func (client *Client) UpdateHDFSWatermark(txID int64, updatedAt time.Time) error {
	return client.updateWatermarks(func(watermarks Watermarks) Watermarks {
		return watermarks.WithHDFS(txID, updatedAt)
	})
}

func (client *Client) UpdateHMSWatermark(eventID int64, updatedAt time.Time) error {
	return client.updateWatermarks(func(watermarks Watermarks) Watermarks {
		return watermarks.WithHMS(eventID, updatedAt)
	})
}

// casBackoff is a varying wait of up to attempt+1 milliseconds, at most 20.
// The clock's nanoseconds are jitter enough to break two writers' lockstep.
func casBackoff(attempt int) time.Duration {
	limit := int64(min(attempt+1, 20)) * int64(time.Millisecond)
	return time.Duration(time.Now().UnixNano() % limit)
}

// maxWatermarkAttempts bounds how often one update re-reads after another
// writer got there first.
const maxWatermarkAttempts = 100

// updateWatermarks changes one stream's watermark as a ZooKeeper
// compare-and-set: it reads the record and its version, applies update, and
// writes only if the version is still the one read; a create races the same
// way. When another writer — the other stream in this process, or another
// daemon's client — got there first, the write is refused (ErrBadVersion,
// ErrNodeExists) and the update starts again from what that writer left, so
// neither stream's progress is overwritten by a stale read. watermarkMu only
// keeps this process's streams from spinning against each other; correctness
// across clients is the version check.
func (client *Client) updateWatermarks(update func(Watermarks) Watermarks) error {
	client.watermarkMu.Lock()
	defer client.watermarkMu.Unlock()
	watermarksPath := client.fullPath(watermarkPath)
	for attempt := 0; attempt < maxWatermarkAttempts; attempt++ {
		payload, stat, err := client.connection.Get(watermarksPath)
		exists := true
		current := Watermarks{LastHDFSTxID: -1, LastHMSEventID: -1, UpdatedAt: time.Unix(0, 0).UTC()}
		switch {
		case errors.Is(err, zk.ErrNoNode):
			exists = false
		case err != nil:
			return fmt.Errorf("read ZooKeeper watermarks: %w", err)
		default:
			if current, err = DecodeWatermarks(payload); err != nil {
				return fmt.Errorf("decode ZooKeeper watermarks: %w", err)
			}
		}
		next, err := json.Marshal(update(current))
		if err != nil {
			return err
		}
		if exists {
			_, err = client.connection.Set(watermarksPath, next, stat.Version)
		} else {
			_, err = client.connection.Create(watermarksPath, next, 0, client.acl)
		}
		if errors.Is(err, zk.ErrBadVersion) || errors.Is(err, zk.ErrNodeExists) || errors.Is(err, zk.ErrNoNode) {
			// Lost the race: back off a random, growing while before the
			// re-read, so two writers in lockstep cannot keep colliding.
			time.Sleep(casBackoff(attempt))
			continue
		}
		if err != nil {
			return fmt.Errorf("write ZooKeeper watermarks: %w", err)
		}
		return nil
	}
	return fmt.Errorf("write ZooKeeper watermarks: lost %d compare-and-set races in a row", maxWatermarkAttempts)
}

func (client *Client) writeWatermarks(watermarks Watermarks) error {
	payload, err := json.Marshal(watermarks)
	if err != nil {
		return err
	}
	watermarksPath := client.fullPath(watermarkPath)
	_, err = client.connection.Set(watermarksPath, payload, -1)
	if errors.Is(err, zk.ErrNoNode) {
		_, err = client.connection.Create(watermarksPath, payload, 0, client.acl)
		if errors.Is(err, zk.ErrNodeExists) {
			_, err = client.connection.Set(watermarksPath, payload, -1)
		}
	}
	if err != nil {
		return fmt.Errorf("write ZooKeeper watermarks: %w", err)
	}
	return nil
}

// ReadDocument returns the JSON document stored at name under the namespace,
// or nil when none has been written. Documents hold small, shared state that
// both the daemon and operator commands touch — recovery-readiness records —
// and live beside the watermarks so a standby reads what the active wrote.
func (client *Client) ReadDocument(name string) ([]byte, error) {
	payload, _, err := client.connection.Get(client.fullPath(name))
	if errors.Is(err, zk.ErrNoNode) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read ZooKeeper document %s: %w", name, err)
	}
	return payload, nil
}

// UpdateDocument applies update to the current document (nil when absent) and
// writes the result with a version check, retrying when another writer got
// there first. A daemon and an operator command may update the same document
// at once; a plain set would let one silently erase the other's change.
func (client *Client) UpdateDocument(name string, update func(current []byte) ([]byte, error)) error {
	documentPath := client.fullPath(name)
	for attempt := 0; attempt < 20; attempt++ {
		current, stat, err := client.connection.Get(documentPath)
		exists := true
		if errors.Is(err, zk.ErrNoNode) {
			current, exists, err = nil, false, nil
		}
		if err != nil {
			return fmt.Errorf("read ZooKeeper document %s: %w", name, err)
		}
		next, err := update(current)
		if err != nil {
			return err
		}
		if exists {
			_, err = client.connection.Set(documentPath, next, stat.Version)
		} else {
			if err := ensurePath(client.connection, path.Dir(documentPath), client.acl); err != nil {
				return err
			}
			_, err = client.connection.Create(documentPath, next, 0, client.acl)
		}
		if errors.Is(err, zk.ErrBadVersion) || errors.Is(err, zk.ErrNodeExists) || errors.Is(err, zk.ErrNoNode) {
			continue
		}
		if err != nil {
			return fmt.Errorf("write ZooKeeper document %s: %w", name, err)
		}
		return nil
	}
	return fmt.Errorf("write ZooKeeper document %s: too many concurrent updates", name)
}

func (client *Client) Close() {
	select {
	case <-client.done:
	default:
		close(client.done)
	}
	client.connected.Store(false)
	client.role.Store("PASSIVE")
	client.connection.Close()
}

func (client *Client) joinElection() error {
	if err := ensurePath(client.connection, client.namespace, client.acl); err != nil {
		return err
	}
	electionRoot := client.fullPath(electionPath)
	if err := ensurePath(client.connection, electionRoot, client.acl); err != nil {
		return err
	}
	candidatePath, err := client.connection.Create(
		electionRoot+"/candidate-",
		[]byte{},
		zk.FlagEphemeral|zk.FlagSequence,
		client.acl,
	)
	if err != nil {
		return fmt.Errorf("join ZooKeeper leader election: %w", err)
	}
	client.candidatePath = candidatePath
	return nil
}

func (client *Client) monitorSession(events <-chan zk.Event) {
	for {
		select {
		case <-client.done:
			return
		case event, ok := <-events:
			if !ok {
				client.connected.Store(false)
				client.role.Store("PASSIVE")
				return
			}
			switch event.State {
			case zk.StateHasSession, zk.StateConnected:
				client.connected.Store(true)
			case zk.StateDisconnected, zk.StateExpired, zk.StateAuthFailed:
				client.connected.Store(false)
				client.role.Store("PASSIVE")
				if event.State == zk.StateExpired || event.State == zk.StateAuthFailed {
					if client.lostOnce.CompareAndSwap(false, true) {
						close(client.lost)
					}
					return
				}
			}
		}
	}
}

func (client *Client) monitorElection() {
	root := client.fullPath(electionPath)
	for {
		children, _, watch, err := client.connection.ChildrenW(root)
		if err != nil {
			client.role.Store("PASSIVE")
			select {
			case <-client.done:
				return
			case <-time.After(250 * time.Millisecond):
				continue
			}
		}
		sort.Strings(children)
		candidate := path.Base(client.candidatePath)
		if len(children) > 0 && children[0] == candidate && client.connected.Load() {
			client.role.Store("ACTIVE")
		} else {
			client.role.Store("PASSIVE")
		}
		select {
		case <-client.done:
			return
		case <-watch:
		case <-time.After(time.Second):
		}
	}
}

func (client *Client) fullPath(name string) string {
	return path.Join(client.namespace, name)
}

func ensurePath(connection *zk.Conn, value string, acl []zk.ACL) error {
	current := ""
	for _, segment := range strings.Split(strings.Trim(value, "/"), "/") {
		if segment == "" {
			continue
		}
		current += "/" + segment
		_, err := connection.Create(current, nil, 0, acl)
		if err != nil && !errors.Is(err, zk.ErrNodeExists) {
			return fmt.Errorf("create ZooKeeper path %s: %w", current, err)
		}
	}
	return nil
}

func splitServers(value string) []string {
	var servers []string
	for _, server := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(server); trimmed != "" {
			servers = append(servers, trimmed)
		}
	}
	return servers
}

func cleanNamespace(value string) string {
	cleaned := path.Clean("/" + strings.TrimSpace(value))
	if cleaned == "/" {
		return "/artio/dr"
	}
	return cleaned
}
