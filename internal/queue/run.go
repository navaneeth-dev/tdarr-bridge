package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	coalesce  = 200 * time.Millisecond
	batchSize = 128
	maxRetry  = time.Minute
)

type schedule struct {
	due     time.Time
	backoff time.Duration
	after   string
}

func (s *schedule) retry() {
	s.backoff = min(max(time.Second, 2*s.backoff), maxRetry)
	s.due = time.Now().Add(s.backoff)
}

func (q *Queue) cleanup(ctx context.Context, b *batch, forget func(context.Context, string) error) error {
	for _, path := range b.removed {
		if err := ctx.Err(); err != nil {
			return err
		}
		removed, err := q.stillRemoved(b, path)
		if err != nil {
			return err
		}
		if !removed {
			continue
		}
		if err := forget(ctx, path); err != nil {
			return fmt.Errorf("forget Tdarr record: %w", err)
		}
		// A delayed delete may refer to a path already reused by a new file.
		// Always target it again, even if another cleanup in this batch fails.
		b.paths = append(b.paths, path)
		if err := q.markForScan(b, path); err != nil {
			return fmt.Errorf("persist follow-up scan: %w", err)
		}
	}
	return nil
}

func (q *Queue) scan(ctx context.Context, b batch, send func(context.Context, string, []string) error) (bool, error) {
	if len(b.paths) == 0 {
		return true, nil
	}
	if err := send(ctx, b.library, b.paths); err != nil {
		return false, fmt.Errorf("scan files: %w", err)
	}
	more, err := q.acknowledge(b)
	if err != nil {
		return false, fmt.Errorf("acknowledge scans: %w", err)
	}
	slog.Info("Scans delivered", "library", b.library, "count", len(b.paths))
	return more, nil
}

// Run delivers one library at a time until ctx is canceled. Only timing and
// cursor hints live in memory; all unacknowledged work survives a restart.
func (q *Queue) Run(ctx context.Context, forget func(context.Context, string) error, send func(context.Context, string, []string) error) {
	pending := make(map[string]*schedule)
	for ctx.Err() == nil {
		b, due, err := q.next(pending)
		if err != nil {
			slog.Error("Unable to read delivery queue", "retry_in", time.Second, "error", err)
			due = time.Now().Add(time.Second)
		}
		count := len(b.paths) + len(b.removed)
		if count == 0 {
			var alarm <-chan time.Time
			if !due.IsZero() {
				alarm = time.After(time.Until(due))
			}
			select {
			case <-ctx.Done():
				return
			case <-q.wake:
			case <-alarm:
			}
			continue
		}

		s := pending[b.library]
		cleanupErr := q.cleanup(ctx, &b, forget)
		if ctx.Err() != nil {
			return
		}
		// A failed cleanup must not prevent delivery of fresh imports.
		more, scanErr := q.scan(ctx, b, send)
		if err := errors.Join(cleanupErr, scanErr); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.retry()
			slog.Warn("Delivery failed", "library", b.library, "retry_in", s.backoff, "error", err)
			continue
		}
		if more && count == batchSize {
			// Continue past the last key so hot paths cannot crowd out older work.
			*s = schedule{due: time.Now(), after: b.last}
		} else {
			delete(pending, b.library)
		}
	}
}
