package queue

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/navaneeth-dev/tdarr-bridge/internal/events"
	bolt "go.etcd.io/bbolt"
)

func TestFreshPathsWinInEitherOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		q := openQueue(t, dir)
		for _, changes := range []events.Changes{
			{"movies": {"/reused": events.Forget, "/fresh": events.Scan}},
			{"movies": {"/reused": events.Scan, "/fresh": events.Forget}},
		} {
			if err := q.Enqueue(changes); err != nil {
				t.Fatal(err)
			}
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		got := drain(t, openQueue(t, dir))
		if !reflect.DeepEqual(got, map[string][]string{"movies": {"/fresh", "/reused"}}) {
			t.Fatalf("lost replacements: %v", got)
		}
	})
}

func TestFreshPathProtectsGlobalDocumentAcrossLibraries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		if err := q.Enqueue(events.Changes{"old": {"/a": events.Forget, "/b": events.Scan}}); err != nil {
			t.Fatal(err)
		}
		if err := q.Enqueue(events.Changes{"new": {"/a": events.Scan, "/b": events.Forget}}); err != nil {
			t.Fatal(err)
		}
		want := map[string][]string{"old": {"/a", "/b"}, "new": {"/a", "/b"}}
		if got := drain(t, q); !reflect.DeepEqual(got, want) {
			t.Fatalf("cross-library change delivered as %v, want %v", got, want)
		}
	})
}

func TestImportSupersedesCleanupDuringBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		if err := q.Enqueue(events.Changes{"tv": {"/a": events.Forget, "/b": events.Forget}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		var forgot, scanned []string
		q.Run(ctx, func(_ context.Context, path string) error {
			forgot = append(forgot, path)
			if path == "/a" {
				enqueue(t, q, map[string][]string{"tv": {"/b"}})
			}
			return nil
		}, func(_ context.Context, _ string, paths []string) error {
			scanned = append(scanned, paths...)
			return nil
		})
		if !slices.Equal(forgot, []string{"/a"}) || !slices.Equal(scanned, []string{"/a", "/b"}) {
			t.Fatalf("forgot %v, scanned %v", forgot, scanned)
		}
	})
}

func TestPartialCleanupFailureKeepsFreshScansMoving(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		if err := q.Enqueue(events.Changes{"tv": {"/a": events.Forget, "/b": events.Forget, "/new": events.Scan}}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		var forgot []string
		var batches [][]string
		q.Run(ctx, func(_ context.Context, path string) error {
			forgot = append(forgot, path)
			if len(forgot) == 2 {
				return errors.New("unavailable")
			}
			return nil
		}, func(_ context.Context, _ string, paths []string) error {
			batch := slices.Clone(paths)
			slices.Sort(batch)
			batches = append(batches, batch)
			return nil
		})
		if !slices.Equal(forgot, []string{"/a", "/b", "/b"}) || !reflect.DeepEqual(batches, [][]string{{"/a", "/new"}, {"/b"}}) {
			t.Fatalf("forgot %v, scanned %v", forgot, batches)
		}
	})
}

func TestLegacyQueueIsScanOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		q := openQueue(t, dir)
		// The original format had no action, just the enqueue transaction ID.
		err := q.db.Update(func(tx *bolt.Tx) error {
			bucket, err := tx.CreateBucket([]byte("movies"))
			if err != nil {
				return err
			}
			return bucket.Put([]byte("/legacy"), binary.BigEndian.AppendUint64(nil, uint64(tx.ID())))
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		got := drain(t, openQueue(t, dir))
		if !reflect.DeepEqual(got, map[string][]string{"movies": {"/legacy"}}) {
			t.Fatalf("legacy queue replayed as %v", got)
		}
	})
}
