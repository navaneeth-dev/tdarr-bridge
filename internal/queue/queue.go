// Package queue stores targeted scans until Tdarr accepts them.
package queue

import (
	"encoding/binary"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Queue supports concurrent producers and a single delivery loop. Each library
// has one bucket keyed by path, containing the ID of its latest enqueue transaction.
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

// Enqueue commits all libraries in one transaction before signaling the worker.
func (q *Queue) Enqueue(batches map[string][]string) error {
	if len(batches) == 0 {
		return nil
	}
	added := false
	err := q.db.Update(func(tx *bolt.Tx) error {
		version := binary.BigEndian.AppendUint64(nil, uint64(tx.ID()))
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
				added = true
			}
			for _, path := range paths {
				if err := bucket.Put([]byte(path), version); err != nil {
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
		key, _ := paths.Seek([]byte(after))
		if string(key) == after {
			key, _ = paths.Next()
		}
		if key == nil {
			key, _ = paths.First()
		}
		for key != nil && len(b.paths) < batchSize {
			b.paths = append(b.paths, string(key))
			key, _ = paths.Next()
		}
		return nil
	})
	return b, due, err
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
