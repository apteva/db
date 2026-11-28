package db

import (
	"errors"
	"fmt"
	"testing"
)

// onPrepared runs fn once, for batch b only, after b's index maintenance was
// prepared and before b takes the writer lock.
func onPrepared(t *testing.T, b *Batch, fn func()) {
	t.Helper()
	done := false
	testBatchPrepared = func(got *Batch) {
		if got == b && !done {
			done = true
			fn()
		}
	}
	t.Cleanup(func() { testBatchPrepared = nil })
}

func indexKeys(t *testing.T, c *Collection, index string, value any) []string {
	t.Helper()
	cur, err := c.NewIndexCursor(bg, index, IndexCursorOptions{Prefix: []any{value}})
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	var out []string
	for ok := cur.First(); ok; ok = cur.Next() {
		out = append(out, string(cur.Key()))
	}
	return out
}

func preparedFixture(t *testing.T) (*DB, *Collection) {
	t.Helper()
	db, err := Open(t.TempDir(), Options{Sync: true, SyncMode: SyncOS})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c := mustCollection(t, db, "users")
	for i := range 50 {
		if err := c.InsertJSON(fmt.Appendf(nil, "u%02d", i), fmt.Appendf(nil, `{"email":"u%02d@x","kind":"old"}`, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.CreateUniqueIndex(bg, "email", "email"); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateIndex(bg, "kind", "kind"); err != nil {
		t.Fatal(err)
	}
	return db, c
}

// With nothing in between, the writer uses the maintenance prepared outside
// its lock, and reads run while the batch is prepared.
func TestPreparedIndexOpsReused(t *testing.T) {
	db, c := preparedFixture(t)
	b := c.NewBatch()
	for i := range 20 {
		b.UpsertJSON(fmt.Appendf(nil, "u%02d", i), fmt.Appendf(nil, `{"email":"u%02d@x","kind":"new"}`, i))
	}
	onPrepared(t, b, func() {
		if _, ok, err := c.Find([]byte("u00"), nil); err != nil || !ok {
			t.Errorf("read between prepare and commit: %v %v", ok, err)
		}
	})
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if db.preparedIndexReuses != 1 {
		t.Fatalf("reuses = %d, want 1", db.preparedIndexReuses)
	}
	if n := len(indexKeys(t, c, "kind", "new")); n != 20 {
		t.Fatalf("kind=new has %d entries", n)
	}
	if err := db.VerifyIndexes(bg); err != nil {
		t.Fatal(err)
	}
}

// A write to a document the batch replaces, between prepare and commit, makes
// the prepared old entries wrong: the writer must compute them again.
func TestPreparedIndexOpsStaleAfterWrite(t *testing.T) {
	db, c := preparedFixture(t)
	b := c.NewBatch()
	b.UpsertJSON([]byte("u01"), []byte(`{"email":"u01@x","kind":"batch"}`))
	onPrepared(t, b, func() {
		if err := c.UpsertJSON([]byte("u01"), []byte(`{"email":"moved@x","kind":"between"}`)); err != nil {
			t.Error(err)
		}
	})
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if db.preparedIndexReuses != 0 {
		t.Fatal("stale preparation was used")
	}
	if got := indexKeys(t, c, "kind", "between"); len(got) != 0 {
		t.Fatalf("stale kind entry %v", got)
	}
	if got := indexKeys(t, c, "email", "moved@x"); len(got) != 0 {
		t.Fatalf("stale email entry %v", got)
	}
	if err := db.VerifyIndexes(bg); err != nil {
		t.Fatal(err)
	}
}

// A conflicting unique value committed between prepare and commit is caught.
func TestPreparedIndexOpsUniqueRace(t *testing.T) {
	db, c := preparedFixture(t)
	b := c.NewBatch()
	b.UpsertJSON([]byte("a"), []byte(`{"email":"same@x"}`))
	onPrepared(t, b, func() {
		if err := c.InsertJSON([]byte("b"), []byte(`{"email":"same@x"}`)); err != nil {
			t.Error(err)
		}
	})
	if err := b.Commit(); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("commit = %v, want duplicate key", err)
	}
	if _, ok, _ := c.Find([]byte("a"), nil); ok {
		t.Fatal("conflicting record committed")
	}
	if err := db.VerifyIndexes(bg); err != nil {
		t.Fatal(err)
	}
}

// An index created between prepare and commit must receive the batch's entry.
func TestPreparedIndexOpsNewIndex(t *testing.T) {
	db, c := preparedFixture(t)
	b := c.NewBatch()
	b.UpsertJSON([]byte("n1"), []byte(`{"email":"n1@x","kind":"k","team":"red"}`))
	onPrepared(t, b, func() {
		if err := c.CreateIndex(bg, "team", "team"); err != nil {
			t.Error(err)
		}
	})
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if db.preparedIndexReuses != 0 {
		t.Fatal("preparation from before the index was used")
	}
	if got := indexKeys(t, c, "team", "red"); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("team=red entries %v", got)
	}
	if err := db.VerifyIndexes(bg); err != nil {
		t.Fatal(err)
	}
}
