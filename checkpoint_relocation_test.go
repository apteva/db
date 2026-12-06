package db

import (
	"fmt"
	"math/rand"
	"reflect"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestCheckpointRelocationScanBudget(t *testing.T) {
	const highWater = 1 << 20
	const tailPage = highWater - 2*relocationSlotsPerBatch - 1
	const pagesPerMap = minMapBytes / PageSize
	pg := &pager{
		hwm: highWater, limit: 8, verify: true,
		pages:     make([]atomic.Pointer[node], highWater),
		maps:      make([][]byte, highWater/pagesPerMap),
		verified:  make([]atomic.Uint64, highWater/64),
		retired:   make([]uint64, highWater/64),
		discarded: make([]uint64, highWater/64),
	}
	pg.maps[len(pg.maps)-1] = make([]byte, minMapBytes)
	t.Cleanup(func() {
		for _, arena := range pg.nodeArenas {
			_ = syscall.Munmap(arena.data)
		}
	})
	for id := uint32(highWater - 3); id > tailPage; id-- {
		pg.free = append(pg.free, id)
	}
	pg.free = append(pg.free, 24, 23, 22, 21, 20)
	for id := uint32(2); id < 10; id++ {
		pg.pages[id].Store(&node{kind: pageInternal})
	}
	pg.resident.Store(8)
	d := &DB{pager: pg}
	// A snapshot can retain an ID for a page that never reached disk.
	// Even a stale tree-page header must not make it a relocation candidate.
	initPage(pg.mappedPage(highWater-1), pageLeaf, 0)
	d.quarantineUntil([]uint32{highWater - 1}, 0)
	// Also leave an unlisted, unwritten slot from older snapshot state.
	live := pg.mappedPage(tailPage)
	initPage(live, pageLeaf, 0)
	live.setCrc(pageCrc(live))

	for batch := uint32(1); batch <= 2; batch++ {
		moved, done, err := d.relocateTailLocked(4, relocationSlotsPerBatch)
		if moved != 0 || done || err != nil || pg.relocateBefore != highWater-batch*relocationSlotsPerBatch {
			t.Fatalf("batch %d: moved=%d done=%v err=%v next=%d", batch, moved, done, err, pg.relocateBefore)
		}
	}
	moved, done, err := d.relocateTailLocked(4, relocationSlotsPerBatch)
	if moved != 1 || !done || err != nil || d.relocations != 1 || pg.relocateBefore != 0 {
		t.Fatalf("last batch: moved=%d done=%v err=%v next=%d", moved, done, err, pg.relocateBefore)
	}
	if pg.hand != 0 || pg.loads != 1 || !pg.pages[tailPage].Load().dirty {
		t.Fatalf("relocation loaded %d descriptors and advanced the eviction hand to %d", pg.loads, pg.hand)
	}
	// Once the checkpoint makes the relocated page clean, trimming can
	// resume its CLOCK sweep from a bounded preliminary batch.
	n := pg.pages[tailPage].Load()
	n.dirty = false
	pg.dirtyN--
	scanned, evicted := pg.evictBatch(nil, pg.evictionTarget(), checkpointEvictionSlotsPerBatch)
	if scanned != checkpointEvictionSlotsPerBatch || evicted != 0 || pg.hand != scanned {
		t.Fatalf("eviction batch: scanned=%d evicted=%d hand=%d", scanned, evicted, pg.hand)
	}
	d.trimCheckpointCache()
	if pg.pages[tailPage].Load() != nil || pg.resident.Load() != 8 {
		t.Fatal("checkpoint trim did not reclaim the clean tail descriptor")
	}
	d.releaseQuarantineLocked()
	if id := pg.allocID(); id != 20 {
		t.Fatalf("allocation used page %d, want the lowest free page 20", id)
	}
	pg.free = []uint32{highWater - 1}
	if id := pg.allocID(); id != highWater-1 || pg.isRetired(id) {
		t.Fatalf("reallocated page %d still has a retired marker", id)
	}
}

func TestCheckpointRelocationIndexedSnapshotAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{CacheBytes: 512 * PageSize, MemtableBytes: 32 << 20, SyncMode: SyncOS}
	d, err := Open(dir, opts)
	mustCompat(t, err)
	defer func() { _ = d.Close() }()
	rows, err := d.Collection("routing_decisions")
	mustCompat(t, err)
	const records = 18000
	rng := rand.New(rand.NewSource(42))
	write := func(round int) {
		for offset := 0; offset < records; offset += 256 {
			batch := rows.NewBatch()
			for i := offset; i < min(offset+256, records); i++ {
				payload := make([]byte, 180+rng.Intn(240))
				for j := range payload {
					payload[j] = byte('a' + rng.Intn(26))
				}
				var doc DocBuilder
				doc.Int("route", int64((i+round)%512))
				doc.String("payload", string(payload))
				err := batch.Upsert([]byte(fmt.Sprintf("%05d", i)), doc.Bytes())
				mustCompat(t, err)
			}
			mustCompat(t, batch.Commit())
		}
		mustCompat(t, d.Checkpoint())
	}
	indexed := func(c *Collection) []string {
		var keys []string
		err := c.Query(bg, []byte(`{"route":19}`), QueryOptions{}, func(k, _ []byte) bool {
			keys = append(keys, string(k))
			return true
		})
		mustCompat(t, err)
		return keys
	}
	write(0)
	mustCompat(t, rows.CreateIndex(bg, "route", "route"))
	write(1)
	before := d.Stats().Relocations
	snap, err := d.Snapshot()
	mustCompat(t, err)
	defer snap.Close()
	frozen, err := snap.Collection("routing_decisions")
	mustCompat(t, err)
	oldKeys := indexed(frozen)
	if len(oldKeys) == 0 {
		t.Fatal("snapshot query returned no rows")
	}
	write(2)
	newKeys := indexed(rows)
	if got := indexed(frozen); !reflect.DeepEqual(got, oldKeys) || reflect.DeepEqual(newKeys, oldKeys) {
		t.Fatalf("snapshot or current index changed unexpectedly: old=%v frozen=%v new=%v", oldKeys, got, newKeys)
	}
	snap.Close()
	for range 4 {
		mustCompat(t, d.Checkpoint())
	}
	if d.Stats().Relocations <= before || d.Stats().IndexScans == 0 {
		t.Fatalf("fixture failed to exercise both relocation and an index: %+v", d.Stats())
	}
	mustCompat(t, d.Verify(bg))
	mustCompat(t, d.VerifyIndexes(bg))
	mustCompat(t, d.Close())
	reopened, err := Open(dir, opts)
	mustCompat(t, err)
	defer reopened.Close()
	rows, err = reopened.OpenCollection("routing_decisions")
	mustCompat(t, err)
	if got := indexed(rows); !reflect.DeepEqual(got, newKeys) {
		t.Fatalf("reopened index returned %v, want %v", got, newKeys)
	}
	mustCompat(t, reopened.Verify(bg))
	mustCompat(t, reopened.VerifyIndexes(bg))
}
