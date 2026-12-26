package queue

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/navaneeth-dev/tdarr-bridge/internal/events"
)

func openQueue(t *testing.T, dir string) *Queue {
	t.Helper()
	q, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	})
	return q
}

func scans(batches map[string][]string) events.Changes {
	changes := make(events.Changes)
	for lib, paths := range batches {
		changes[lib] = make(map[string]events.Action)
		for _, path := range paths {
			changes[lib][path] = events.Scan
		}
	}
	return changes
}

func noCleanup(t *testing.T) func(context.Context, string) error {
	return func(_ context.Context, path string) error {
		t.Fatalf("unexpected removal of %s", path)
		return nil
	}
}

func enqueue(t *testing.T, q *Queue, batches map[string][]string) {
	t.Helper()
	if err := q.Enqueue(scans(batches)); err != nil {
		t.Fatal(err)
	}
}

func drain(t *testing.T, q *Queue) map[string][]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	got := make(map[string][]string)
	q.Run(ctx, noCleanup(t), func(_ context.Context, library string, paths []string) error {
		if len(paths) == 0 || len(paths) > batchSize {
			t.Fatalf("invalid batch size: %d", len(paths))
		}
		got[library] = append(got[library], paths...)
		return nil
	})
	return got
}

func TestDurableDedupAndRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		q := openQueue(t, dir)
		enqueue(t, q, map[string][]string{"a": {"/old", "/old"}, "b": {"/old"}})
		enqueue(t, q, map[string][]string{"a": {"/new", "/old"}})
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}

		q = openQueue(t, dir)
		want := map[string][]string{"a": {"/new", "/old"}, "b": {"/old"}}
		if got := drain(t, q); !reflect.DeepEqual(got, want) {
			t.Fatalf("delivered %v, want %v", got, want)
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if got := drain(t, openQueue(t, dir)); len(got) != 0 {
			t.Fatalf("replayed acknowledged scans: %v", got)
		}
	})
}

func TestFailedEnqueueRollsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		if _, err := Open(filepath.Join(dir, "missing")); err == nil {
			t.Fatal("opened a queue in a nonexistent directory")
		}
		q := openQueue(t, dir)
		enqueue(t, q, map[string][]string{"a": {"/before"}})
		if err := q.Enqueue(scans(map[string][]string{"a": {"/partial", ""}})); err == nil {
			t.Fatal("accepted an empty path")
		}
		if got := drain(t, q); !reflect.DeepEqual(got, map[string][]string{"a": {"/before"}}) {
			t.Fatalf("failed enqueue changed pending scans: %v", got)
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if err := q.Enqueue(scans(map[string][]string{"a": {"/after"}})); err == nil {
			t.Fatal("accepted work after close")
		}
	})
}

func TestEnqueueDuringDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		enqueue(t, q, map[string][]string{"a": {"/one", "/two"}})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var calls [][]string
		q.Run(ctx, noCleanup(t), func(_ context.Context, library string, paths []string) error {
			calls = append(calls, paths)
			if len(calls) == 1 {
				enqueue(t, q, map[string][]string{library: {"/one", "/three"}})
			}
			return nil
		})
		if !reflect.DeepEqual(calls, [][]string{{"/one", "/two"}, {"/one", "/three"}}) {
			t.Fatalf("in-flight updates delivered as %v", calls)
		}
	})
}

func TestConcurrentProducersAndBoundedBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		var wg sync.WaitGroup
		want := []string{"/shared"}
		for i := range 8 {
			paths := []string{"/shared"}
			for j := range batchSize / 2 {
				paths = append(paths, fmt.Sprintf("/%d/%03d", i, j))
			}
			want = append(want, paths[1:]...)
			wg.Go(func() {
				if err := q.Enqueue(scans(map[string][]string{"a": paths})); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		got := drain(t, q)["a"]
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("concurrent scans changed or lost: received %d, want %d unique paths", len(got), len(want))
		}
	})
}

func TestContinuousInputCannotPostponeDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		start := time.Now()
		const count, interval = 20, 40 * time.Millisecond
		for i := range count {
			time.AfterFunc(time.Duration(i+1)*interval, func() {
				if err := q.Enqueue(scans(map[string][]string{"a": {fmt.Sprintf("/%d", i)}})); err != nil {
					t.Error(err)
				}
			})
		}
		total := 0
		q.Run(ctx, noCleanup(t), func(_ context.Context, _ string, paths []string) error {
			if total == 0 && (len(paths) < 2 || time.Since(start) >= count*interval) {
				t.Fatalf("first delivery: %d scans after %s", len(paths), time.Since(start))
			}
			total += len(paths)
			return nil
		})
		if total != count {
			t.Fatalf("delivered %d scans, want %d", total, count)
		}
	})
}

func TestBackoffIsBoundedAndPerLibrary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := openQueue(t, t.TempDir())
		enqueue(t, q, map[string][]string{"offline": {"/old"}})
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		var attempts []time.Time
		var healthy []time.Time
		q.Run(ctx, noCleanup(t), func(_ context.Context, library string, paths []string) error {
			if library == "online" {
				healthy = append(healthy, time.Now())
				return nil
			}
			attempts = append(attempts, time.Now())
			if len(attempts) == 4 {
				time.AfterFunc(50*time.Millisecond, func() {
					if err := q.Enqueue(scans(map[string][]string{"offline": {"/new"}, "online": {"/ready"}})); err != nil {
						t.Error(err)
					}
				})
			}
			if len(attempts) < 10 {
				return errors.New("unavailable")
			}
			if !slices.Equal(paths, []string{"/new", "/old"}) {
				t.Fatalf("pending scans lost during outage: %v", paths)
			}
			return nil
		})
		if len(attempts) != 10 || len(healthy) != 1 || healthy[0].Sub(attempts[3]) >= time.Second {
			t.Fatalf("delivery times: offline %v, online %v", attempts, healthy)
		}
		prev := attempts[1].Sub(attempts[0])
		if prev < time.Second {
			t.Fatalf("first retry after only %s", prev)
		}
		for i := 2; i < len(attempts); i++ {
			delay := attempts[i].Sub(attempts[i-1])
			if delay != min(2*prev, maxRetry) {
				t.Fatalf("retry after %s followed delay of %s", delay, prev)
			}
			prev = delay
		}
	})
}

func TestShutdownPreservesUnacknowledgedScans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		q := openQueue(t, dir)
		want := map[string][]string{"a": {"/pending"}}
		enqueue(t, q, want)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		called := false
		q.Run(ctx, noCleanup(t), func(ctx context.Context, _ string, _ []string) error {
			called = true
			<-ctx.Done()
			return ctx.Err()
		})
		if !called {
			t.Fatal("delivery did not start")
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if got := drain(t, openQueue(t, dir)); !reflect.DeepEqual(got, want) {
			t.Fatalf("lost interrupted delivery: %v", got)
		}
	})
}
