// Package queue stores targeted file changes until Tdarr accepts them.
package queue

import (
	"encoding/binary"
	"path/filepath"
	"time"

	"github.com/navaneeth-dev/tdarr-bridge/internal/events"
	bolt "go.etcd.io/bbolt"
)

// Queue supports concurrent producers and a single delivery loop. Each library
// has one bucket keyed by path. Scans retain v1.0.0's eight-byte transaction ID;
// an extra marker means the old database record must be forgotten first.
type Queue struct {
	db   *bolt.DB
	wake chan struct{}
}

func Open(dir string) (*Queue, error) {
	db, err := bolt.Open(filepath.Join(dir, "queue.db"), 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	return &Queue{db: db, wake: make(chan struct{}, 1)}, nil
}

func (q *Queue) Close() error {
	return q.db.Close()
}

func needsCleanup(value []byte) bool {
	return len(value) == 9 && value[8] == 1
}

// Enqueue commits all libraries in one transaction before signaling the worker.
func (q *Queue) Enqueue(batches events.Changes) error {
	if len(batches) == 0 {
		return nil
	}
	added := false
	err := q.db.Update(func(tx *bolt.Tx) error {
		scan := binary.BigEndian.AppendUint64(nil, uint64(tx.ID()))
		forget := append(scan, 1)
		// FileJSONDB keys are global, even when two mappings use different
		// library IDs. Collect the pending buckets once for this transaction.
		var pending []*bolt.Bucket
		if err := tx.ForEach(func(_ []byte, bucket *bolt.Bucket) error {
			pending = append(pending, bucket)
			return nil
		}); err != nil {
			return err
		}
		for library, paths := range batches {
			if len(paths) == 0 {
				continue
			}
			name := []byte(library)
			bucket := tx.Bucket(name)
			if bucket == nil {
				var err error
				bucket, err = tx.CreateBucket(name)
				if err != nil {
					return err
				}
				pending = append(pending, bucket)
				added = true
			}
			for path, action := range paths {
				key := []byte(path)
				value := scan
				if action == events.Forget {
					value = forget
					for _, other := range pending {
						if old := other.Get(key); old != nil && !needsCleanup(old) {
							value = scan
							break
						}
					}
				} else {
					// Supersede pending cleanup in any alias of the new path.
					for _, other := range pending {
						if other != bucket && needsCleanup(other.Get(key)) {
							if err := other.Put(key, scan); err != nil {
								return err
							}
						}
					}
				}
				if err := bucket.Put(key, value); err != nil {
					return err
				}
			}
		}
		return nil
	})
	// Existing libraries already have a deadline. A burst must neither reset
	// that deadline nor wake the worker on every individual update.
	if err == nil && added {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
	return err
}

type batch struct {
	library  string
	paths    []string
	removed  []string
	last     string
	snapshot uint64
}

// next takes a short read snapshot. Never hold a transaction across a send:
// producers must be able to commit even while the remote service is stalled.
func (q *Queue) next(pending map[string]*schedule) (batch, time.Time, error) {
	var b batch
	var due time.Time
	err := q.db.View(func(tx *bolt.Tx) error {
		now := time.Now()
		var library []byte
		libs := tx.Cursor()
		for name, _ := libs.First(); name != nil; name, _ = libs.Next() {
			s := pending[string(name)]
			if s == nil {
				s = &schedule{due: now.Add(coalesce)}
				pending[string(name)] = s
			}
			if library == nil || s.due.Before(due) {
				library, due = name, s.due
			}
		}
		if library == nil || due.After(now) {
			return nil
		}

		b.library = string(library)
		b.snapshot = uint64(tx.ID())
		paths := tx.Bucket(library).Cursor()
		after := pending[b.library].after
		key, value := paths.Seek([]byte(after))
		if string(key) == after {
			key, value = paths.Next()
		}
		if key == nil {
			key, value = paths.First()
		}
		for key != nil && len(b.paths)+len(b.removed) < batchSize {
			b.last = string(key)
			if needsCleanup(value) {
				b.removed = append(b.removed, b.last)
			} else {
				b.paths = append(b.paths, b.last)
			}
			key, value = paths.Next()
		}
		return nil
	})
	return b, due, err
}

// A fresh import may have superseded this cleanup while an earlier request
// in the same batch was running. Recheck immediately before each removeOne.
func (q *Queue) stillRemoved(b *batch, path string) (bool, error) {
	var removed bool
	err := q.db.View(func(tx *bolt.Tx) error {
		removed = needsCleanup(tx.Bucket([]byte(b.library)).Get([]byte(path)))
		return nil
	})
	return removed, err
}

// Persist the transition before scanning. An outage or restart during the
// follow-up scan must not keep removing a record Tdarr may have recreated.
func (q *Queue) markForScan(b *batch, path string) error {
	return q.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(b.library))
		key := []byte(path)
		value := bucket.Get(key)
		if binary.BigEndian.Uint64(value) > b.snapshot {
			return nil
		}
		return bucket.Put(key, value[:8])
	})
}

func (q *Queue) acknowledge(b batch) (bool, error) {
	more := false
	err := q.db.Update(func(tx *bolt.Tx) error {
		name := []byte(b.library)
		bucket := tx.Bucket(name)
		for _, path := range b.paths {
			key := []byte(path)
			// A newer transaction requested this path again during delivery.
			if binary.BigEndian.Uint64(bucket.Get(key)) > b.snapshot {
				continue
			}
			if err := bucket.Delete(key); err != nil {
				return err
			}
		}
		if key, _ := bucket.Cursor().First(); key == nil {
			return tx.DeleteBucket(name)
		}
		more = true
		return nil
	})
	return more, err
}
