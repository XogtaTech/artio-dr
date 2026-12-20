package hmsstream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

const defaultBatchSize = 1000

var ErrUninitializedWatermark = errors.New("HMS watermark is uninitialized; complete metadata bootstrap before continuous replication")
var ErrLeadershipLost = errors.New("active HMS replication leadership was lost")

type Source interface {
	GetNextNotifications(context.Context, int64, int) ([]Notification, error)
}

type State interface {
	Connected() bool
	Role() string
	ReadWatermarks() (zkstate.Watermarks, error)
	UpdateHMSWatermark(int64, time.Time) error
}

type Sink interface {
	Handle(context.Context, Event) error
}

type NotificationGapError struct {
	Watermark        int64
	FirstAvailableID int64
}

func (gap NotificationGapError) Error() string {
	return fmt.Sprintf(
		"HMS notification gap after event %d: first available event is %d; metadata bootstrap is required",
		gap.Watermark,
		gap.FirstAvailableID,
	)
}

type Poller struct {
	Source       Source
	State        State
	Sink         Sink
	PollInterval time.Duration
	BatchSize    int
	Now          func() time.Time

	// DataCurrent, when set, must report true before any notification is
	// replayed. It is the metadata-after-data ordering gate: the HDFS stream
	// and this poller are independent, so without it an ADD_PARTITION can land
	// on the DR metastore while the partition's files are still queued or
	// failing on the data plane — DDL pointing at data that does not exist.
	// The wiring in main reports whether the HDFS poller completed a pass
	// recently; an idle cluster keeps reporting true because "no edits" also
	// means "nothing pending".
	DataCurrent func() bool

	// Ready fires once after the first successful applied batch, so the daemon
	// can distinguish "HMS configured" from "HMS actually live".
	Ready func()

	loggedWait time.Time

	// OnReplayFailure fires when a notification cannot be applied. Optional;
	// it feeds artio_dr_metadata_replay_failures_total.
	OnReplayFailure func()

	// OnPollResult reports, once per pass, how many notifications were waiting
	// and when the oldest of them was recorded by the primary. Pending zero
	// means level with the metastore.
	//
	// The oldest pending event is the reference, not the newest handled one: a
	// lag measured from what was last applied keeps ageing on a quiet cluster
	// that has nothing left to apply, and would climb through any alert
	// threshold while DR was perfectly current.
	OnPollResult func(oldestPending time.Time, pending int)

	// BeforeCheckpoint, when set, runs after a batch is handled and before its
	// watermark is written; an error fails the batch, which is read again.
	// Anything the sink noted about the batch must be durable by then: once
	// the watermark moves past an event, it is never read again.
	BeforeCheckpoint func() error
}

func (poller Poller) Run(ctx context.Context) error {
	if poller.Source == nil || poller.State == nil || poller.Sink == nil {
		return errors.New("HMS source, state, and sink are required")
	}
	if poller.PollInterval <= 0 {
		return errors.New("HMS poll interval must be positive")
	}
	watermarks, err := poller.State.ReadWatermarks()
	if err != nil {
		return err
	}
	if watermarks.LastHMSEventID < 0 {
		return ErrUninitializedWatermark
	}

	ticker := time.NewTicker(poller.PollInterval)
	defer ticker.Stop()
	becameReady := false
	for {
		if poller.active() {
			if poller.DataCurrent != nil && !poller.DataCurrent() {
				poller.logWaiting()
			} else if err := poller.pollOnce(ctx, &watermarks); err != nil {
				return err
			} else if !becameReady {
				becameReady = true
				if poller.Ready != nil {
					poller.Ready()
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// logWaiting records one line per wait episode rather than per tick: a gate
// that holds for an hour must not write an hour of log spam.
func (poller *Poller) logWaiting() {
	now := time.Now()
	if !poller.loggedWait.IsZero() && now.Sub(poller.loggedWait) < time.Minute {
		return
	}
	poller.loggedWait = now
	fmt.Println("artio-dr: HMS replay paused — waiting for the HDFS stream to catch up (metadata-after-data ordering)")
}

func (poller Poller) pollOnce(ctx context.Context, watermarks *zkstate.Watermarks) error {
	batchSize := poller.BatchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	notifications, err := poller.Source.GetNextNotifications(ctx, watermarks.LastHMSEventID, batchSize)
	if err != nil {
		return fmt.Errorf("poll HMS notifications after event %d: %w", watermarks.LastHMSEventID, err)
	}
	lastEventID := watermarks.LastHMSEventID
	if poller.OnPollResult != nil {
		// Reported before the batch is applied, so the figure describes what
		// was waiting rather than what is left.
		oldest := time.Time{}
		pending := 0
		for _, notification := range notifications {
			if notification.EventID <= watermarks.LastHMSEventID {
				continue
			}
			if stamp := Normalize(notification).Timestamp; !stamp.IsZero() &&
				(oldest.IsZero() || stamp.Before(oldest)) {
				oldest = stamp
			}
			pending++
		}
		poller.OnPollResult(oldest, pending)
	}
	for _, notification := range notifications {
		if notification.EventID <= lastEventID {
			continue
		}
		if notification.EventID != lastEventID+1 {
			return NotificationGapError{Watermark: lastEventID, FirstAvailableID: notification.EventID}
		}
		if !poller.active() {
			return ErrLeadershipLost
		}
		if err := poller.Sink.Handle(ctx, Normalize(notification)); err != nil {
			if poller.OnReplayFailure != nil {
				poller.OnReplayFailure()
			}
			return fmt.Errorf("handle HMS event %d: %w", notification.EventID, err)
		}
		lastEventID = notification.EventID
	}
	if lastEventID == watermarks.LastHMSEventID {
		return nil
	}
	if !poller.active() {
		return ErrLeadershipLost
	}
	if poller.BeforeCheckpoint != nil {
		if err := poller.BeforeCheckpoint(); err != nil {
			return fmt.Errorf("record HMS batch ending at event %d before checkpoint: %w", lastEventID, err)
		}
	}
	now := poller.Now
	if now == nil {
		now = time.Now
	}
	updatedAt := now().UTC()
	if err := poller.State.UpdateHMSWatermark(lastEventID, updatedAt); err != nil {
		return fmt.Errorf("checkpoint HMS event %d: %w", lastEventID, err)
	}
	watermarks.LastHMSEventID = lastEventID
	watermarks.UpdatedAt = updatedAt
	return nil
}

func (poller Poller) active() bool {
	return poller.State.Connected() && poller.State.Role() == "ACTIVE"
}
