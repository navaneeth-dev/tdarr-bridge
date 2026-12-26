package queue

import (
	"context"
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

// Run delivers one library at a time until ctx is canceled. Only timing and
// cursor hints live in memory; all unacknowledged work survives a restart.
func (q *Queue) Run(ctx context.Context, send func(context.Context, string, []string) error) {
	pending := make(map[string]*schedule)
	for ctx.Err() == nil {
		b, due, err := q.next(pending)
		if err != nil {
			slog.Error("Unable to read delivery queue", "retry_in", time.Second, "error", err)
			due = time.Now().Add(time.Second)
		}
		if len(b.paths) == 0 {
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
		if err := send(ctx, b.library, b.paths); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.retry()
			slog.Warn("Scan delivery failed", "library", b.library, "count", len(b.paths), "retry_in", s.backoff, "error", err)
			continue
		}
		more, err := q.acknowledge(b)
		if err != nil {
			s.retry()
			slog.Error("Unable to acknowledge delivered scans", "library", b.library, "count", len(b.paths), "retry_in", s.backoff, "error", err)
			continue
		}
		slog.Info("Scans delivered", "library", b.library, "count", len(b.paths))
		if more && len(b.paths) == batchSize {
			// Continue a backlog past the last sent key so hot paths at the
			// front of the bucket cannot crowd out older pending work.
			*s = schedule{due: time.Now(), after: b.paths[len(b.paths)-1]}
		} else {
			delete(pending, b.library)
		}
	}
}
