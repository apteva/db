package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fillBackupSource(t *testing.T, db *DB, docs int, pad int) *Collection {
	t.Helper()
	c := mustCollection(t, db, "items")
	body := make([]byte, pad)
	for i := range body {
		body[i] = 'x'
	}
	for i := 0; i < docs; i++ {
		doc := fmt.Sprintf(`{"n":%d,"pad":%q}`, i, body)
		if err := c.InsertJSON([]byte(fmt.Sprintf("k%08d", i)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func countItems(t *testing.T, db *DB) int64 {
	t.Helper()
	n, err := mustCollection(t, db, "items").CountDocuments(bg, nil, CountOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestBackupWithOptionsLimitsRateAndReports(t *testing.T) {
	src, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	fillBackupSource(t, src, 4000, 1000) // about 4 MB of records
	var calls []int64
	dir := filepath.Join(t.TempDir(), "backup")
	started := time.Now()
	err = src.BackupWithOptions(bg, dir, BackupOptions{
		MaxBytesPerSecond: 8 << 20,
		Progress:          func(n int64) { calls = append(calls, n) },
	})
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	if len(calls) < 2 {
		t.Fatalf("progress calls = %v", calls)
	}
	for i := 1; i < len(calls); i++ {
		if calls[i] <= calls[i-1] {
			t.Fatalf("progress not increasing: %v", calls)
		}
	}
	total := calls[len(calls)-1]
	if total < 4000*1000 {
		t.Fatalf("progress total %d below the records' size", total)
	}
	// The limit applies after each MiB, so the copy takes at least the time
	// the last full MiB was due.
	floor := time.Duration(float64(total-copyPaceStep) / float64(8<<20) * float64(time.Second))
	if elapsed < floor {
		t.Fatalf("copy took %v, limit allows no less than %v", elapsed, floor)
	}
	got, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	if n := countItems(t, got); n != 4000 {
		t.Fatalf("restored %d items", n)
	}
	if err = got.Verify(bg); err != nil {
		t.Fatal(err)
	}
}

func TestBackupDuringWritesIsASnapshot(t *testing.T) {
	src, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	c := fillBackupSource(t, src, 2000, 200)
	stop := make(chan struct{})
	var wrote atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := c.InsertJSON([]byte(fmt.Sprintf("w%08d", i)), []byte(`{"n":-1}`)); err != nil {
				t.Error(err)
				return
			}
			wrote.Add(1)
		}
	}()
	before := countItems(t, src)
	dir := filepath.Join(t.TempDir(), "backup")
	err = src.BackupWithOptions(bg, dir, BackupOptions{MaxBytesPerSecond: 1 << 20})
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	after := countItems(t, src)
	got, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	n := countItems(t, got)
	if n < before || n > after {
		t.Fatalf("backup holds %d items; source had %d before and %d after", n, before, after)
	}
	if after <= before {
		t.Fatalf("writer made no progress during the backup (%d writes)", wrote.Load())
	}
	if err = got.Verify(bg); err != nil {
		t.Fatal(err)
	}
	if err = got.VerifyIndexes(bg); err != nil {
		t.Fatal(err)
	}
}

func TestBackupWithOptionsCancelRemovesCopy(t *testing.T) {
	src, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	fillBackupSource(t, src, 3000, 1000)
	ctx, cancel := context.WithCancel(bg)
	dir := filepath.Join(t.TempDir(), "backup")
	err = src.BackupWithOptions(ctx, dir, BackupOptions{
		MaxBytesPerSecond: 1 << 20,
		Progress:          func(int64) { cancel() },
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if _, err = os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("cancelled backup left %s: %v", dir, err)
	}
}
