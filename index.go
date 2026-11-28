package db

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"unicode/utf8"
)

// Secondary indexes live in the same B+tree under a reserved key prefix, so
// they are maintained in the same batch as the document (atomic on replay),
// checkpointed, snapshotted, compacted and recovered with it.
//
//	catalog entry: \x00 c <coll u32 BE> <name>             -> {"id":n,"field":"path"}
//	index entry:   \x00 i <id u32 BE> <valkey> <pk> <pklen u16 BE> -> (empty)
//
// Indexes belong to a collection: the catalog key carries the collection
// id, and entries hold the primary key within that collection.
//
// <valkey> is an order-preserving encoding of the indexed value whose byte
// order matches compareValues, so a prefix scan yields primary keys ordered
// by the indexed field. The primary key length trails the entry, so the
// primary key is recovered without parsing the value encoding. An array
// field yields one entry per scalar element (a multikey index). Numbers are
// indexed as float64: integers beyond 2^53 may share an entry, but the
// executor re-checks every predicate on the fetched document.
// reservedPrefix leads catalog and index entries; user keys start at 0x01.
const reservedPrefix = 0x00

var (
	ErrIndexExists = errors.New("aptevadb: index already exists")
	ErrNoSuchIndex = errors.New("aptevadb: no such index")
)

type indexDef struct {
	ID            uint32       `json:"id"`
	Field         string       `json:"field"`
	Unique        bool         `json:"unique,omitempty"`
	Fields        []IndexField `json:"fields,omitempty"`
	Encoding      uint8        `json:"encoding,omitempty"`
	NullsDistinct bool         `json:"nulls_distinct,omitempty"`
	Sparse        bool         `json:"sparse,omitempty"`
	Name          string       `json:"-"`
	Coll          uint32       `json:"-"` // owning collection, from the catalog key
}

func catalogKey(coll uint32, name string) []byte {
	k := []byte{reservedPrefix, 'c', 0, 0, 0, 0}
	binary.BigEndian.PutUint32(k[2:], coll)
	return append(k, name...)
}

func indexPrefix(id uint32) []byte {
	b := []byte{reservedPrefix, 'i', 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[2:], id)
	return b
}

// indexTag is the leading byte of a value's encoding; it follows rank order.
func indexTag(v value) byte { return byte(rank(v)) }

// encodeIndexValue appends the order-preserving encoding of a scalar.
func encodeIndexValue(dst []byte, v value) []byte {
	dst = append(dst, indexTag(v))
	switch v.k {
	case kBool:
		dst = append(dst, byte(v.i))
	case kInt, kFloat:
		n := v.num()
		if n == 0 {
			n = 0
		}
		bits := math.Float64bits(n)
		if bits&(1<<63) != 0 {
			bits = ^bits // negatives: reverse their order
		} else {
			bits |= 1 << 63 // positives above negatives
		}
		dst = binary.BigEndian.AppendUint64(dst, bits)
	case kString:
		for _, c := range v.s {
			if c == 0 {
				dst = append(dst, 0, 0xff)
			} else {
				dst = append(dst, c)
			}
		}
		dst = append(dst, 0, 0)
	}
	return dst
}

func indexable(v value) bool {
	switch v.k {
	case kNull, kBool, kInt, kFloat, kString:
		return true
	}
	return false
}

// indexEntryKey builds the entry key for (value, primary key).
func indexEntryKey(id uint32, v value, pk []byte) []byte {
	k := encodeIndexValue(indexPrefix(id), v)
	k = append(k, pk...)
	return binary.BigEndian.AppendUint16(k, uint16(len(pk)))
}

// primaryKeyOf recovers the primary key from an entry key.
func primaryKeyOf(k []byte) []byte {
	if len(k) < 2 {
		return nil
	}
	n := int(binary.BigEndian.Uint16(k[len(k)-2:]))
	if n > len(k)-2 {
		return nil
	}
	return k[len(k)-2-n : len(k)-2]
}

// prefixEnd returns the smallest key greater than every key with prefix p,
// or nil when there is none within a byte-string order.
func prefixEnd(p []byte) []byte { return prefixEndInto(nil, p) }

// prefixEndInto is prefixEnd writing into dst[:0].
func prefixEndInto(dst, p []byte) []byte {
	out := append(dst[:0], p...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

// indexedValues lists the scalar values of a document field that get
// entries: the value itself, or each scalar element of an array.
func indexedValues(doc []byte, field string, fn func(v value)) {
	if _, _, ok := docDir(doc); !ok {
		return
	}
	v := pathValue(value{k: kDoc, s: doc}, field)
	switch {
	case v.k == kArray:
		walkArray(v.s, func(e value) bool {
			if indexable(e) {
				fn(e)
			}
			return true
		})
	case indexable(v):
		fn(v)
	}
}

// indexOps appends to b the entry deletions and insertions that changing
// key from oldDoc to newDoc (nil: absent) requires.
func indexOps(defs []indexDef, b *Batch, key, oldDoc, newDoc []byte) error {
	var err error
	for _, d := range defs {
		if d.Encoding == 2 {
			for _, change := range []struct {
				doc []byte
				del bool
			}{{oldDoc, true}, {newDoc, false}} {
				err = indexEntries(change.doc, d, key, func(ek []byte, _ bool) error { return b.add(ek, nil, change.del) })
				if err != nil {
					return err
				}
			}
			continue
		}
		if oldDoc != nil {
			indexedValues(oldDoc, d.Field, func(v value) {
				if err == nil {
					err = b.add(indexEntryKey(d.ID, v, key), nil, true)
					if err == nil && v.isNum() && v.num() == 0 {
						err = b.add(legacyZeroEntryKey(d.ID, key), nil, true)
					}
				}
			})
		}
		if newDoc != nil {
			indexedValues(newDoc, d.Field, func(v value) {
				if err == nil {
					err = b.add(indexEntryKey(d.ID, v, key), nil, false)
				}
			})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// ---- catalog

type indexCatalog struct {
	mu       sync.RWMutex
	defs     []indexDef
	nextID   uint32
	scans    uint64                         // index-driven aggregations, for tests and stats
	building map[uint32]map[string]struct{} // indexes being built: keys written meanwhile
}

// anyBuilding reports whether an index build is in progress.
func (ic *indexCatalog) anyBuilding() bool {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	return len(ic.building) > 0
}

// touched returns the set of keys written while index id is being built,
// or nil. The set itself is only touched under the writer lock.
func (ic *indexCatalog) touched(id uint32) map[string]struct{} {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	return ic.building[id]
}

// loadIndexes reads the catalog and removes the entries of any index that
// has none: a build interrupted by a crash. Called during open, before any
// writer.
func (db *DB) loadIndexes() error {
	db.idx.defs = nil
	db.idx.nextID = 1
	lo := []byte{reservedPrefix, 'c'}
	hi := []byte{reservedPrefix, 'd'}
	var invalid error
	seenIDs := map[uint32]bool{}
	err := db.scan(view{db, nil}, lo, hi, func(k, v []byte) bool {
		var d indexDef

		if len(k) <= 6 || len(k) > MaxKeySize || json.Unmarshal(v, &d) != nil || d.ID == 0 || !validIndexDef(d) || seenIDs[d.ID] || (d.Unique && db.readFormat != 0 && db.readFormat < 6) || (db.readFormat != 0 && db.readFormat < 7 && (d.Encoding != 0 || len(d.Fields) > 0 || d.NullsDistinct || d.Sparse)) {
			invalid = ErrCorrupt
			return false
		}
		d.Coll = binary.BigEndian.Uint32(k[2:])
		d.Name = string(k[6:])
		if _, ok := db.collectionByID(d.Coll); !ok {
			invalid = ErrCorrupt
			return false
		}
		seenIDs[d.ID] = true
		db.idx.defs = append(db.idx.defs, d)
		if d.ID >= db.idx.nextID {
			db.idx.nextID = d.ID + 1
		}
		return true
	})
	if err != nil {
		return err
	}
	if invalid != nil {
		return invalid
	}
	return db.sweepOrphanEntries()
}

// sweepOrphanEntries deletes index entries whose index is not in the
// catalog. It seeks once per index id present, so a clean file costs one
// short scan per index.
func (db *DB) sweepOrphanEntries() error {
	known := map[uint32]bool{}
	for _, d := range db.idx.defs {
		known[d.ID] = true
	}
	cur := []byte{reservedPrefix, 'i'}
	end := []byte{reservedPrefix, 'j'}
	for {
		var first []byte
		err := db.scan(view{db, nil}, cur, end, func(k, _ []byte) bool {
			first = append([]byte(nil), k...)
			return false
		})
		if err != nil {
			return err
		}
		if first == nil || len(first) < 6 {
			return nil
		}
		id := binary.BigEndian.Uint32(first[2:])
		pfx := indexPrefix(id)
		if !known[id] {
			if err := db.deleteRange(context.Background(), pfx, prefixEnd(pfx)); err != nil {
				return err
			}
		}
		cur = prefixEnd(pfx)
	}
}

// indexDefs returns the catalog's definitions. The slice is never modified
// once handed out: every change installs a fresh one, so callers iterate
// it without the lock.
func (db *DB) indexDefs() []indexDef {
	db.idx.mu.RLock()
	defer db.idx.mu.RUnlock()
	return db.idx.defs
}

// withDef returns a new slice holding defs and def.
func withDef(defs []indexDef, def indexDef) []indexDef {
	out := make([]indexDef, 0, len(defs)+1)
	out = append(out, defs...)
	return append(out, def)
}

// withoutDef returns a new slice holding defs minus the one with id.
func withoutDef(defs []indexDef, id uint32) []indexDef {
	out := make([]indexDef, 0, len(defs))
	for _, d := range defs {
		if d.ID != id {
			out = append(out, d)
		}
	}
	return out
}

// hasIndexes reports whether any collection has an index.
func (db *DB) hasIndexes() bool {
	db.idx.mu.RLock()
	defer db.idx.mu.RUnlock()
	return len(db.idx.defs) > 0
}

// Indexes lists the default collection's index names and fields.
func (db *DB) Indexes() map[string]string { return db.def.Indexes() }

// CreateIndex builds an index on a document field of the default
// collection.
func (db *DB) CreateIndex(ctx context.Context, name, field string, opts ...IndexOptions) error {
	return db.def.CreateIndex(ctx, name, field, opts...)
}

// DropIndex removes an index of the default collection.
func (db *DB) DropIndex(ctx context.Context, name string) error { return db.def.DropIndex(ctx, name) }

// CreateIndex builds an index on a document field (a dotted path is
// allowed). The definition is registered first, so writes made during the
// build maintain it and their keys are left to that maintenance; the
// existing documents are read from a snapshot, their entries sorted and
// inserted in order (leaves fill completely and each costs one descent),
// without log records: a checkpoint makes them durable before the catalog
// entry is logged. A crash before that leaves entries with no catalog
// entry, which the next open removes. Compaction waits for the build.
//
// ctx cancels the build between its steps; a cancelled build leaves no
// trace but entries the next open sweeps.
func (c *Collection) CreateIndex(ctx context.Context, name, field string, opts ...IndexOptions) error {
	if len(opts) > 1 {
		return ErrPipeline
	}
	if len(opts) == 1 && (opts[0].Unique || opts[0].NullsDistinct || opts[0].Sparse) {
		return c.createExactIndex(ctx, name, []IndexField{{Field: field}}, opts[0], false)
	}
	if c.snap != nil {
		return ErrReadOnly
	}
	c.db.colls.create.Lock()
	defer c.db.colls.create.Unlock()
	ctx = orBackground(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if !validIndexName(name) || field == "" || !utf8.ValidString(field) {
		return fmt.Errorf("%w: index name and field are required", ErrPipeline)
	}
	if err := c.check(); err != nil {
		return err
	}
	db := c.db
	db.idx.mu.Lock()
	for _, d := range db.idx.defs {
		if d.Name == name && d.Coll == c.id {
			db.idx.mu.Unlock()
			return ErrIndexExists
		}
	}
	def := indexDef{ID: db.idx.nextID, Field: field, Name: name, Coll: c.id, Encoding: 2}
	db.idx.nextID++
	db.idx.defs = withDef(db.idx.defs, def)
	if db.idx.building == nil {
		db.idx.building = map[uint32]map[string]struct{}{}
	}
	db.idx.building[def.ID] = map[string]struct{}{}
	db.idx.mu.Unlock()
	db.mu.Lock()
	db.bulkLoads++
	db.mu.Unlock()
	done := func(keep bool) {
		db.idx.mu.Lock()
		delete(db.idx.building, def.ID)
		if !keep {
			db.idx.defs = withoutDef(db.idx.defs, def.ID)
		}
		db.idx.mu.Unlock()
		db.mu.Lock()
		db.bulkLoads--
		db.mu.Unlock()
	}
	fail := func(err error) error {
		done(false)
		return err
	}
	// 0. apply what is buffered: the bulk inserts below go straight to the
	// tree, and a buffered tombstone for one of their keys (a swept or
	// dropped index that used this id) would otherwise shadow them. With
	// nothing buffered there is nothing to apply, and the checkpoint would
	// only cost its syncs.
	db.mu.RLock()
	buffered := db.imm != nil || (db.mt != nil && db.mt.len() > 0)
	db.mu.RUnlock()
	if buffered {
		if err := db.Checkpoint(); err != nil {
			return fail(err)
		}
	}
	// 1. entries from a snapshot
	s, err := db.Snapshot()
	if err != nil {
		return fail(err)
	}
	var arena []byte
	var refs []entryRef
	paths := splitPaths([]string{field})
	vals := make([]value, 1)
	hints := make([]int, 1)
	pfx := indexPrefix(def.ID)
	var cerr error
	add := func(k []byte, v value) {
		if checkUniqueValue(v) != nil {
			cerr = ErrIndexValue
			return
		}
		off := len(arena)
		arena = encodeExactIndexValue(append(arena, pfx...), v)
		arena = appendExactPrimaryKey(arena, k)
		if len(arena)-off > MaxIndexKeySize {
			cerr = ErrKeySize
			arena = arena[:off]
			return
		}
		if len(arena)+len(refs)*16 > MaxTransactionBytes {
			cerr = ErrTransactionTooLarge
			arena = arena[:off]
			return
		}
		refs = append(refs, newEntryRef(arena, off, len(arena)-off))
	}
	err = c.bound(s).Scan(nil, nil, func(k, doc []byte) bool {
		if len(refs)&4095 == 4095 {
			if cerr = ctx.Err(); cerr != nil {
				return false
			}
		}
		if _, _, ok := docDir(doc); !ok {
			return true
		}
		extractFields(doc, paths, vals, hints)
		v := vals[0]
		switch {
		case v.k == kArray:
			count, _, _ := arrayHeader(v.s)
			var distinct map[string]bool
			if count > 16 {
				distinct = map[string]bool{}
			}
			var seen []value
			walkArray(v.s, func(e value) bool {
				if !indexable(e) {
					return true
				}
				if distinct != nil {
					key := string(encodeExactIndexValue(nil, e))
					if distinct[key] {
						return true
					}
					distinct[key] = true
				}
				for _, sv := range seen {
					if compareValues(sv, e) == 0 && sv.k == e.k {
						return true
					}
				}
				if distinct == nil {
					seen = append(seen, e)
				}
				add(k, e)
				return true
			})
		case indexable(v):
			add(k, v)
		}
		return cerr == nil
	})
	s.Close()
	if err == nil {
		err = cerr
	}
	if err != nil {
		return fail(err)
	}
	// 2. sort: mostly by the fixed-width head of the encoded value
	slices.SortFunc(refs, func(a, b entryRef) int {
		if a.head != b.head {
			return cmp.Compare(a.head, b.head)
		}
		return bytes.Compare(a.key(arena), b.key(arena))
	})
	// 3. insert in order, in chunks under the writer lock, skipping keys
	// that maintenance has handled since the snapshot
	const chunk = 2000
	for start := 0; start < len(refs); start += chunk {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		db.mu.Lock()
		if db.closed || db.failed != nil {
			db.mu.Unlock()
			return fail(ErrClosed)
		}
		touched := db.idx.touched(def.ID)
		db.sortedLoad = true
		si := sortedInserter{db: db}
		var last []byte
		for _, r := range refs[start:min(len(refs), start+chunk)] {
			ek := r.key(arena)
			if _, skip := touched[string(primaryKeyOfDef(def, ek))]; skip {
				continue
			}
			if bytes.Equal(ek, last) {
				continue // an array holding the same value twice
			}
			last = ek
			if err := si.insert(ek, nil); err != nil {
				db.failed = err
				db.sortedLoad = false
				db.mu.Unlock()
				return fail(err)
			}
		}
		db.sortedLoad = false
		needCkpt := db.needCheckpoint()
		db.mu.Unlock()
		if needCkpt {
			db.requestCheckpoint()
		}
	}
	arena, refs = nil, nil
	// 4. make the entries durable, then announce the index
	if err := db.Checkpoint(); err != nil {
		return fail(err)
	}
	meta, _ := json.Marshal(def)
	b := db.NewBatch()
	b.internal = true
	if err := b.add(catalogKey(c.id, name), meta, false); err != nil {
		return fail(err)
	}
	if err := b.Commit(); err != nil {
		return fail(err)
	}
	done(true)
	return nil
}

// entryRef locates one entry key in the build arena, with the first eight
// bytes after the index prefix and tag (the value's fixed-width encoding
// for numbers, the start of a string) for cheap ordering.
type entryRef struct {
	off, n uint32
	head   uint64
}

func newEntryRef(arena []byte, off, n int) entryRef {
	r := entryRef{off: uint32(off), n: uint32(n)}
	var h [8]byte
	copy(h[:], arena[off+7:off+n]) // past the 6-byte prefix and the tag
	r.head = binary.BigEndian.Uint64(h[:])
	return r
}

func (r entryRef) key(arena []byte) []byte { return arena[r.off : r.off+r.n] }

// DropIndex removes an index and all its entries.
func (c *Collection) DropIndex(ctx context.Context, name string) error {
	return c.dropIndexAtomic(orBackground(ctx), name)
}

// ---- planning

// indexRange is one contiguous entry-key range of an index.
type indexRange struct{ lo, hi []byte }

// indexRangesFor turns a predicate on an indexed field into entry ranges.
func indexRangesFor(def indexDef, p pred) ([]indexRange, bool) {
	pfx := indexPrefix(def.ID)
	eq := func(v value) indexRange {
		lo := indexScalarPrefix(def, pfx, v)
		hi := prefixEnd(lo)
		if def.Encoding != 2 && v.isNum() && v.num() == 0 {
			lo = legacyZeroPrefix(def.ID)
		}
		return indexRange{lo, hi}
	}
	tagEnd := func(v value) []byte { return prefixEnd(append(append([]byte(nil), pfx...), indexTag(v))) }
	tagStart := func(v value) []byte { return append(append([]byte(nil), pfx...), indexTag(v)) }
	switch p.op {
	case opPrefix:
		if p.v.k != kString {
			return nil, false
		}
		lo := append(append([]byte(nil), pfx...), indexTag(p.v))
		for _, b := range p.v.s {
			if b == 0 {
				lo = append(lo, 0, 0xff)
			} else {
				lo = append(lo, b)
			}
		}
		return []indexRange{{lo, prefixEnd(lo)}}, true
	case opEq:
		if len(def.Fields) == 0 && p.v.k == kNull {
			return nil, false
		}
		if !indexable(p.v) {
			return nil, false
		}
		return []indexRange{eq(p.v)}, true
	case opIn:
		var rs []indexRange
		for _, v := range p.in {
			if len(def.Fields) == 0 && v.k == kNull {
				return nil, false
			}
			if !indexable(v) {
				return nil, false
			}
			rs = append(rs, eq(v))
		}
		sort.Slice(rs, func(i, j int) bool { return bytes.Compare(rs[i].lo, rs[j].lo) < 0 })
		return rs, true
	case opGt, opGte, opLt, opLte:
		if !p.v.isNum() && p.v.k != kString {
			return nil, false
		}
		v := eq(p.v)
		switch p.op {
		case opGt:
			if def.Encoding != 2 && p.v.isNum() {
				return []indexRange{{v.lo, tagEnd(p.v)}}, true
			}
			return []indexRange{{v.hi, tagEnd(p.v)}}, true
		case opGte:
			return []indexRange{{v.lo, tagEnd(p.v)}}, true
		case opLt:
			if def.Encoding != 2 && p.v.isNum() {
				return []indexRange{{tagStart(p.v), v.hi}}, true
			}
			return []indexRange{{tagStart(p.v), v.lo}}, true
		default:
			return []indexRange{{tagStart(p.v), v.hi}}, true
		}
	}
	return nil, false
}

// rawScan iterates internal keys through the collection's view, for index
// entries.
func (c *Collection) rawScan(lo, hi []byte, fn func(key, val []byte) bool) error {
	return c.db.scan(c.view(), lo, hi, fn)
}

// indexedSource picks one indexable predicate of the pipeline's leading
// $match and returns a source over just the matching documents; see
// indexPlan for when that is done.
func (c *Collection) indexedSource(preds []pred) (src Source, count int, ok bool) {
	ip, ok := c.indexPlan(preds)
	if !ok {
		return nil, -1, false
	}
	return c.rangesSource(context.Background(), ip), ip.count, true
}

// indexPlan is a chosen index access: the primary keys its entry ranges
// name, each once, in entry order, collected during the counting pass so
// the entries are read only once.
type indexPlan struct {
	pks    [][]byte
	count  int
	name   string
	memory int64
}

// indexPlan picks one indexable predicate of a leading $match. Equality and
// $in are preferred over ranges. The entries are counted first (a key-only
// pass): the index is used only while it names at most a quarter of the
// collection, since reading documents one by one, about twice a scan's cost
// each, comes to more than scanning them near a third to a half. The executor
// still checks every predicate on each document.
func (c *Collection) indexPlan(preds []pred) (indexPlan, bool) {
	return c.indexPlanBudget(preds, DefaultQueryMemoryBytes)
}
func (c *Collection) indexPlanBudget(preds []pred, budget int64) (indexPlan, bool) {
	preds = flattenConjunction(preds)
	if len(preds) == 0 {
		return indexPlan{}, false
	}
	defs := c.indexDefs()
	if len(defs) == 0 {
		return indexPlan{}, false
	}
	// Past indexCountMin entries the choice matters, so it takes the collection's
	// real size; an estimate can be several times off in either direction.
	size := -1
	// collect each candidate's primary keys (bounded) and take the fewest;
	// several ranges, or a range a multikey document may fall in more than
	// once, are deduplicated
	var best indexPlan
	found := false
	var pkbuf []byte
	// candidates are exact multi-field or descending indexes over an
	// equality or $in prefix and an optional range on the next field, the longest
	// prefix first, then single-field indexes over one predicate each; the
	// fewest entries so far bound every later count
	type candidate struct {
		d     indexDef
		rs    []indexRange
		uniq  bool // each document has at most one entry in rs
		score int
	}
	var cands []candidate
	for _, d := range defs {
		if d.Encoding != 2 || len(d.Fields) == 0 || len(d.Fields) == 1 && !d.Fields[0].Desc {
			continue
		}
		if d.Sparse && !sparseCovers(d, preds) {
			continue
		}
		rs, prefix, ranged, err := exactIndexRanges(d, preds)
		if err != nil || prefix == 0 && !ranged {
			continue
		}
		score := prefix * 2
		if ranged {
			score++
		}
		cands = append(cands, candidate{d, rs, true, score})
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
	for _, p := range preds {
		for _, d := range defs {
			if len(d.Fields) > 1 || (len(d.Fields) == 1 && d.Fields[0].Desc) || d.Field != p.field {
				continue
			}
			if rs, ok := indexRangesFor(d, p); ok {
				cands = append(cands, candidate{d, rs, len(rs) == 1 && p.op == opEq && !(p.v.isNum() && p.v.num() == 0), 0})
			}
		}
	}
	for _, cand := range cands {
		d, rs := cand.d, cand.rs
		limit := indexCountMin
		if found {
			limit = best.count
		} else if size >= 0 {
			limit = max(indexCountMin, size/indexCountShare)
		}
		var offs []int
		over := false
		collect := func() error {
			var seen map[string]struct{}
			if !cand.uniq {
				seen = map[string]struct{}{}
			}
			pkbuf, offs, over = pkbuf[:0], offs[:0], false
			for _, r := range rs {
				err := c.rawScan(r.lo, r.hi, func(k, _ []byte) bool {
					pk := primaryKeyOfDef(d, k)
					if pk == nil {
						return true
					}
					if seen != nil {
						if _, dup := seen[string(pk)]; dup {
							return true
						}
						seen[string(pk)] = struct{}{}
					}
					if int64(len(pkbuf))+int64(len(offs))*8+int64(len(seen))*64+int64(len(pk))*2 > budget/2 || len(offs)/2 >= limit {
						over = true
						return false
					}
					offs = append(offs, len(pkbuf), len(pkbuf)+len(pk))
					pkbuf = append(pkbuf, pk...)
					return true
				})
				if err != nil {
					return err
				}
				if over {
					return nil
				}
			}
			return nil
		}
		if err := collect(); err != nil {
			return indexPlan{}, false
		}
		if over && !found && size < 0 {
			var err error
			if size, err = c.collectionSize(defs); err != nil {
				return indexPlan{}, false
			}
			if wider := size / indexCountShare; wider > limit {
				limit = wider
				if err := collect(); err != nil {
					return indexPlan{}, false
				}
			}
		}
		if over {
			continue // a scan reads that many documents faster, or another index does better
		}
		pks := make([][]byte, 0, len(offs)/2)
		flat := append([]byte(nil), pkbuf...)
		for i := 0; i < len(offs); i += 2 {
			pks = append(pks, flat[offs[i]:offs[i+1]:offs[i+1]])
		}
		best, found = indexPlan{pks: pks, count: len(pks), name: d.Name, memory: int64(len(flat) + len(pks)*24)}, true
	}
	if !found {
		return indexPlan{}, false
	}
	c.db.idx.mu.Lock()
	c.db.idx.scans++
	c.db.idx.mu.Unlock()
	return best, true
}

// indexCountMin is the smallest entry count an index is used up to, however
// small the collection. indexCountShare is the share of a larger collection
// it is used up to: one document in this many.
const (
	indexCountMin   = 1 << 12
	indexCountShare = 4
)

// collectionSize counts documents through an exact index, which holds one entry
// for each, reading no documents. Other indexes can omit or repeat documents, so
// without an exact one it falls back on the estimate.
func (c *Collection) collectionSize(defs []indexDef) (int, error) {
	for _, d := range defs {
		if d.Encoding != 2 || len(d.Fields) == 0 || len(d.Fields) == 1 && !d.Fields[0].Desc || d.Sparse {
			continue
		}
		lo, err := encodeIndexTuple(d, nil)
		if err != nil {
			return 0, err
		}
		hi := prefixEnd(lo)
		n := 0
		err = c.db.scanLeaves(c.view(), lo, hi, func(lv leafView) bool {
			n += lv.j - lv.i
			return true
		})
		if errors.Is(err, errNeedMerge) {
			n = 0
			err = c.rawScan(lo, hi, func(_, _ []byte) bool {
				n++
				return true
			})
		}
		return n, err
	}
	return c.approxCount()
}

// rangesSource yields the documents the plan's primary keys name, in
// entry order.
func (c *Collection) rangesSource(ctx context.Context, ip indexPlan) Source {
	return pksSource(ctx, c, ip.pks)
}

func pksSource(ctx context.Context, c *Collection, pks [][]byte) Source {
	return func(yield func(k, v []byte) bool) error {
		var vbuf []byte
		for i, pk := range pks {
			if i&1023 == 1023 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			doc, ok, err := c.Find(pk, vbuf)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			vbuf = doc
			if !yield(pk, doc) {
				return nil
			}
		}
		return nil
	}
}

// rangesShards splits an index access into n sources of primary keys, for
// a parallel run, at least 256 documents each.
func (c *Collection) rangesShards(ctx context.Context, ip indexPlan, n int) ([]Source, error) {
	pks := ip.pks
	n = max(1, min(n, (len(pks)+255)/256))
	var out []Source
	for i := 0; i < n; i++ {
		out = append(out, pksSource(ctx, c, pks[len(pks)*i/n:len(pks)*(i+1)/n]))
	}
	return out, nil
}

// VerifyIndexes checks every index of every collection against the
// documents: each entry's document exists and carries the value, and each
// document's indexed values have entries. It reads everything.
func (db *DB) VerifyIndexes(ctx context.Context) error {
	ctx = orBackground(ctx)
	s, err := db.readSnapshot()
	if err != nil {
		return err
	}
	defer s.Close()
	defs := s.indexes
	for _, d := range defs {
		if err := ctx.Err(); err != nil {
			return err
		}
		var c *Collection
		for _, cc := range s.collections {
			if cc.id == d.Coll {
				c = cc.bound(s)
				break
			}
		}
		ok := c != nil
		if !ok {
			return fmt.Errorf("aptevadb: index %s belongs to unknown collection %d", d.Name, d.Coll)
		}
		if d.Encoding == 2 {
			if err := verifyExactIndex(ctx, c, d); err != nil {
				return err
			}
			continue
		}
		pfx := indexPrefix(d.ID)
		entries := map[string]int{}
		err := db.scan(view{db, s}, pfx, prefixEnd(pfx), func(k, _ []byte) bool {
			entries[string(k)]++
			return true
		})
		if err != nil {
			return err
		}
		var missing error
		uniqueValues := map[string][]uniqueOwner{}
		err = c.Scan(nil, nil, func(k, doc []byte) bool {
			seen := map[string]struct{}{} // one entry per distinct value of a document
			indexedValues(doc, d.Field, func(v value) {
				if d.Unique {
					if err := checkUniqueValue(v); err != nil {
						missing = err
						return
					}
					vk := string(encodeIndexValue(indexPrefix(d.ID), v))
					for _, owner := range uniqueValues[vk] {
						if owner.pk != string(k) && compareValues(owner.value, v) == 0 {
							missing = ErrDuplicateKey
							return
						}
					}
					owned := v
					owned.s = append([]byte(nil), v.s...)
					uniqueValues[vk] = append(uniqueValues[vk], uniqueOwner{string(k), owned})
				}
				ek := string(indexEntryKey(d.ID, v, k))
				if _, dup := seen[ek]; dup {
					return
				}
				seen[ek] = struct{}{}
				if v.isNum() && v.num() == 0 {
					legacy := string(legacyZeroEntryKey(d.ID, k))
					n := entries[ek] + entries[legacy]
					if entries[ek] > 0 {
						entries[ek]--
					}
					if entries[legacy] > 0 {
						entries[legacy]--
					}
					if n == 0 {
						missing = fmt.Errorf("aptevadb: index %s: missing zero entry for key %q", d.Name, k)
					}
					return
				}
				if entries[ek] == 0 {
					missing = fmt.Errorf("aptevadb: index %s: missing entry for key %q", d.Name, k)
				} else {
					entries[ek]--
				}
			})
			return missing == nil
		})
		if err == nil {
			err = missing
		}
		if err != nil {
			return err
		}
		for k, n := range entries {
			if n > 0 {
				return fmt.Errorf("aptevadb: index %s: stale entry for primary key %q", d.Name, primaryKeyOf([]byte(k)))
			}
		}
	}
	return nil
}

// Format 3–5 may encode -0 separately. Queries span both adjacent zero
// encodings; subsequent updates remove the old key and write canonical +0.
func legacyZeroPrefix(id uint32) []byte {
	k := append(indexPrefix(id), indexTag(value{k: kInt}))
	return binary.BigEndian.AppendUint64(k, math.MaxInt64)
}
func legacyZeroEntryKey(id uint32, pk []byte) []byte {
	k := append(legacyZeroPrefix(id), pk...)
	return binary.BigEndian.AppendUint16(k, uint16(len(pk)))
}
