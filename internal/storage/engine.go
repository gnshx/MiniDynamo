package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/gnshx/MiniDynamo/internal/storage/compaction"
	"github.com/gnshx/MiniDynamo/internal/storage/manifest"
	"github.com/gnshx/MiniDynamo/internal/storage/memtable"
	"github.com/gnshx/MiniDynamo/internal/storage/record"
	"github.com/gnshx/MiniDynamo/internal/storage/sstable"
	"github.com/gnshx/MiniDynamo/internal/storage/wal"
)

// Config configures the custom LSM-tree storage engine.
type Config struct {
	Dir                 string
	Durability          DurabilityMode
	MemTableMaxBytes    int64
	MaxKeySize          int
	MaxValueSize        int
	BlockSize           int
	BloomFPR            float64
	CompactionThreshold int
}

func (c *Config) applyDefaults() {
	if c.Durability == "" {
		c.Durability = DurabilitySync
	}
	if c.MemTableMaxBytes <= 0 {
		c.MemTableMaxBytes = DefaultMemTableMaxBytes
	}
	if c.MaxKeySize <= 0 {
		c.MaxKeySize = DefaultMaxKeySize
	}
	if c.MaxValueSize <= 0 {
		c.MaxValueSize = DefaultMaxValueSize
	}
	if c.BlockSize <= 0 {
		c.BlockSize = sstable.DefaultBlockSize
	}
	if c.BloomFPR <= 0 || c.BloomFPR >= 1 {
		c.BloomFPR = sstable.DefaultBloomFPR
	}
	if c.CompactionThreshold <= 0 {
		c.CompactionThreshold = 4
	}
}

// Stats exposes runtime LSM-tree storage metrics.
type Stats struct {
	Sequence        uint64         `json:"sequence"`
	MemTableBytes   int64          `json:"memtable_bytes"`
	MemTableKeys    int            `json:"memtable_keys"`
	ImmutableCount  int            `json:"immutable_count"`
	SSTableCount    int            `json:"sstable_count"`
	WALBytes        int64          `json:"wal_bytes"`
	LastFlushedSeq  uint64         `json:"last_flushed_seq"`
	FlushCount      uint64         `json:"flush_count"`
	CompactionCount uint64         `json:"compaction_count"`
	Durability      DurabilityMode `json:"durability"`
	TruncatedTail   bool           `json:"truncated_tail_on_recovery"`
}

type immEntry struct {
	mem    *memtable.MemTable
	maxSeq uint64
}

// Engine is MiniDynamo's custom persistent LSM-tree KV storage engine:
// WAL -> Active MemTable -> Immutable MemTables -> SSTables (Bloom + Sparse Index + CRC32C)
// with atomic MANIFEST.json updates, size-tiered k-way merge compaction, and WAL reclamation.
type Engine struct {
	cfg Config

	writeMu   sync.Mutex // serializes sequence allocation + WAL append + rotation
	flushMu   sync.Mutex // serializes SSTable flushes & compactions (never holds writeMu/stateMu during I/O)
	stateMu   sync.RWMutex
	flushCh   chan struct{}
	flushDone chan struct{}

	mem             *memtable.MemTable
	imms            []immEntry // oldest first, newest last
	tables          []*sstable.Table
	manifest        *manifest.Manifest
	walFile         *wal.WAL
	seq             uint64
	flushCount      uint64
	compactionCount uint64
	closed          bool
	truncatedTail   bool
}

func tablePath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", id))
}

// Open initializes the storage directory, loads MANIFEST.json, opens SSTables,
// cleans orphan files, replays WAL entries > LastFlushedSeq, and starts the flush worker.
func Open(cfg Config) (*Engine, error) {
	cfg.applyDefaults()
	if cfg.Durability != DurabilitySync && cfg.Durability != DurabilityAsync && cfg.Durability != DurabilityNone {
		return nil, fmt.Errorf("invalid durability mode: %s", cfg.Durability)
	}
	if cfg.Dir == "" && cfg.Durability != DurabilityNone {
		return nil, fmt.Errorf("storage directory is required when durability=%s", cfg.Durability)
	}

	mem := memtable.New()
	mf := &manifest.Manifest{Version: 1, NextTableID: 1}
	var tables []*sstable.Table
	var maxSeq uint64
	var wf *wal.WAL
	var truncated bool

	if cfg.Durability != DurabilityNone {
		if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
			return nil, err
		}
		var err error
		mf, err = manifest.Load(cfg.Dir)
		if err != nil {
			return nil, fmt.Errorf("load manifest: %w", err)
		}
		maxSeq = mf.LastFlushedSeq

		liveIDs := make(map[uint64]bool, len(mf.Tables))
		// Open tables newest-first so reads consult newer tables first.
		sortedMeta := make([]sstable.Meta, len(mf.Tables))
		copy(sortedMeta, mf.Tables)
		sort.Slice(sortedMeta, func(i, j int) bool {
			if sortedMeta[i].MaxSeq != sortedMeta[j].MaxSeq {
				return sortedMeta[i].MaxSeq > sortedMeta[j].MaxSeq
			}
			return sortedMeta[i].ID > sortedMeta[j].ID
		})
		for _, meta := range sortedMeta {
			tbl, err := sstable.Open(tablePath(cfg.Dir, meta.ID), meta.ID, meta.Level)
			if err != nil {
				for _, opened := range tables {
					_ = opened.Close()
				}
				return nil, fmt.Errorf("open SSTable %d: %w", meta.ID, err)
			}
			tables = append(tables, tbl)
			liveIDs[meta.ID] = true
			if tbl.Meta.MaxSeq > maxSeq {
				maxSeq = tbl.Meta.MaxSeq
			}
		}

		// Clean orphan .sst/.tmp files not referenced in MANIFEST.json.
		if entries, err := os.ReadDir(cfg.Dir); err == nil {
			for _, de := range entries {
				name := de.Name()
				if strings.HasSuffix(name, ".tmp") {
					_ = os.Remove(filepath.Join(cfg.Dir, name))
					continue
				}
				if strings.HasSuffix(name, ".sst") {
					base := strings.TrimSuffix(name, ".sst")
					id, perr := strconv.ParseUint(base, 10, 64)
					if perr == nil && !liveIDs[id] {
						_ = os.Remove(filepath.Join(cfg.Dir, name))
					}
				}
			}
		}

		walPath := filepath.Join(cfg.Dir, "wal.log")
		recs, validOffset, wasTruncated, err := wal.Replay(walPath, cfg.MaxKeySize, cfg.MaxValueSize)
		if err != nil {
			for _, opened := range tables {
				_ = opened.Close()
			}
			return nil, err
		}
		truncated = wasTruncated
		for _, r := range recs {
			if r.Seq > mf.LastFlushedSeq {
				mem.Apply(r)
			}
			if r.Seq > maxSeq {
				maxSeq = r.Seq
			}
		}
		syncOnWrite := cfg.Durability == DurabilitySync
		wf, err = wal.Open(walPath, syncOnWrite, cfg.MaxKeySize, cfg.MaxValueSize)
		if err != nil {
			for _, opened := range tables {
				_ = opened.Close()
			}
			return nil, err
		}
		if wasTruncated {
			if err := wf.Truncate(validOffset); err != nil {
				_ = wf.Close()
				for _, opened := range tables {
					_ = opened.Close()
				}
				return nil, err
			}
		}
	}

	eng := &Engine{
		cfg:           cfg,
		flushCh:       make(chan struct{}, 1),
		flushDone:     make(chan struct{}),
		mem:           mem,
		tables:        tables,
		manifest:      mf,
		walFile:       wf,
		seq:           maxSeq,
		truncatedTail: truncated,
	}
	if cfg.Durability != DurabilityNone {
		go eng.flushLoop()
	} else {
		close(eng.flushDone)
	}
	return eng, nil
}

func (e *Engine) flushLoop() {
	defer close(e.flushDone)
	for range e.flushCh {
		_ = e.Flush()
	}
}

func (e *Engine) validate(op OpType, key, value []byte) error {
	if op != OpPut && op != OpDelete {
		return fmt.Errorf("%w: %d", ErrInvalidOp, op)
	}
	if len(key) == 0 {
		return ErrKeyEmpty
	}
	if len(key) > e.cfg.MaxKeySize {
		return ErrKeyTooLarge
	}
	if op == OpPut && len(value) > e.cfg.MaxValueSize {
		return ErrValueTooLarge
	}
	return nil
}

// Put durably writes (key, value) and returns the assigned sequence number.
func (e *Engine) Put(key, value []byte) (uint64, error) {
	return e.Batch([]BatchOp{{Op: OpPut, Key: key, Value: value}})
}

// Delete durably writes a tombstone for key and returns the assigned sequence number.
func (e *Engine) Delete(key []byte) (uint64, error) {
	return e.Batch([]BatchOp{{Op: OpDelete, Key: key}})
}

// Batch applies one or more mutations atomically to the WAL before updating memory.
// If WAL write/sync fails, no mutation is applied to the MemTable and the error is returned.
func (e *Engine) Batch(ops []BatchOp) (uint64, error) {
	if len(ops) == 0 {
		e.stateMu.RLock()
		seq := e.seq
		e.stateMu.RUnlock()
		return seq, nil
	}
	for _, op := range ops {
		if err := e.validate(op.Op, op.Key, op.Value); err != nil {
			return 0, err
		}
	}

	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	e.stateMu.RLock()
	if e.closed {
		e.stateMu.RUnlock()
		return 0, ErrClosed
	}
	nextSeq := e.seq
	e.stateMu.RUnlock()

	recs := make([]Record, len(ops))
	for i, op := range ops {
		nextSeq++
		var val []byte
		if op.Op == OpPut {
			val = op.Value
		}
		recs[i] = Record{Seq: nextSeq, Op: op.Op, Key: op.Key, Value: val}
	}

	// 1. WAL first (propagate errors before modifying in-memory state).
	if e.walFile != nil {
		if err := e.walFile.AppendBatch(recs); err != nil {
			return 0, err
		}
	}

	// 2. Apply to active MemTable and rotate if threshold exceeded.
	shouldFlush := false
	e.stateMu.Lock()
	for _, r := range recs {
		e.mem.Apply(r)
	}
	e.seq = nextSeq
	if e.cfg.Durability != DurabilityNone && e.mem.SizeBytes() >= e.cfg.MemTableMaxBytes {
		e.imms = append(e.imms, immEntry{mem: e.mem, maxSeq: e.seq})
		e.mem = memtable.New()
		shouldFlush = true
	}
	e.stateMu.Unlock()

	if shouldFlush {
		select {
		case e.flushCh <- struct{}{}:
		default:
		}
	}
	return nextSeq, nil
}

// Get checks active MemTable -> immutable MemTables (newest-first) -> SSTables (newest-first).
// Returns ErrNotFound if absent or shadowed by a tombstone. Never holds writeMu during disk I/O.
func (e *Engine) Get(key []byte) ([]byte, uint64, error) {
	if len(key) == 0 {
		return nil, 0, ErrKeyEmpty
	}
	e.stateMu.RLock()
	if e.closed {
		e.stateMu.RUnlock()
		return nil, 0, ErrClosed
	}
	active := e.mem
	imms := make([]immEntry, len(e.imms))
	copy(imms, e.imms)
	tables := make([]*sstable.Table, len(e.tables))
	copy(tables, e.tables)
	e.stateMu.RUnlock()

	if entry, ok := active.Get(key); ok {
		if entry.Op == OpDelete {
			return nil, 0, ErrNotFound
		}
		return entry.Value, entry.Seq, nil
	}
	for i := len(imms) - 1; i >= 0; i-- {
		if entry, ok := imms[i].mem.Get(key); ok {
			if entry.Op == OpDelete {
				return nil, 0, ErrNotFound
			}
			return entry.Value, entry.Seq, nil
		}
	}
	for _, tbl := range tables {
		rec, hit, err := tbl.Get(key)
		if err != nil {
			return nil, 0, err
		}
		if hit {
			if rec.Op == OpDelete {
				return nil, 0, ErrNotFound
			}
			return rec.Value, rec.Seq, nil
		}
	}
	return nil, 0, ErrNotFound
}

// Flush freezes any non-empty active MemTable and flushes all immutable MemTables to SSTables,
// atomically updates MANIFEST.json, reclaims flushed WAL entries, and triggers compaction if needed.
func (e *Engine) Flush() error {
	if e.cfg.Durability == DurabilityNone {
		return nil
	}
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	// Rotate active MemTable if non-empty and queue empty.
	e.stateMu.Lock()
	if e.closed {
		e.stateMu.Unlock()
		return nil
	}
	if e.mem.Len() > 0 && len(e.imms) == 0 {
		e.imms = append(e.imms, immEntry{mem: e.mem, maxSeq: e.seq})
		e.mem = memtable.New()
	}
	e.stateMu.Unlock()

	for {
		e.stateMu.RLock()
		if len(e.imms) == 0 {
			e.stateMu.RUnlock()
			break
		}
		imm := e.imms[0]
		nextID := e.manifest.NextTableID
		e.stateMu.RUnlock()

		recs := imm.mem.SortedEntries()
		if len(recs) == 0 {
			e.stateMu.Lock()
			e.imms = e.imms[1:]
			e.stateMu.Unlock()
			continue
		}

		path := tablePath(e.cfg.Dir, nextID)
		meta, err := sstable.Write(nextID, 0, path, recs, e.cfg.BlockSize, e.cfg.BloomFPR)
		if err != nil {
			return err
		}
		tbl, err := sstable.Open(path, nextID, 0)
		if err != nil {
			return err
		}

		e.stateMu.Lock()
		newMF := e.manifest.Clone()
		newMF.NextTableID = nextID + 1
		if imm.maxSeq > newMF.LastFlushedSeq {
			newMF.LastFlushedSeq = imm.maxSeq
		}
		newMF.Tables = append(newMF.Tables, meta)
		e.stateMu.Unlock()

		// Crash-safe publication: MANIFEST.json is atomically swapped before dropping imm or WAL.
		if err := newMF.Save(e.cfg.Dir); err != nil {
			_ = tbl.Close()
			_ = os.Remove(path)
			return err
		}

		e.stateMu.Lock()
		e.manifest = newMF
		e.tables = append([]*sstable.Table{tbl}, e.tables...)
		e.imms = e.imms[1:]
		e.flushCount++
		e.stateMu.Unlock()
	}

	if err := e.reclaimWAL(); err != nil {
		return err
	}
	e.stateMu.RLock()
	shouldCompact := len(e.tables) >= e.cfg.CompactionThreshold
	e.stateMu.RUnlock()
	if shouldCompact {
		return e.compactLocked()
	}
	return nil
}

// Compact triggers size-tiered k-way merge compaction across all current SSTables.
func (e *Engine) Compact() error {
	if e.cfg.Durability == DurabilityNone {
		return nil
	}
	e.flushMu.Lock()
	defer e.flushMu.Unlock()
	return e.compactLocked()
}

func (e *Engine) compactLocked() error {
	e.stateMu.RLock()
	if len(e.tables) < 2 {
		e.stateMu.RUnlock()
		return nil
	}
	oldTables := make([]*sstable.Table, len(e.tables))
	copy(oldTables, e.tables)
	nextID := e.manifest.NextTableID
	e.stateMu.RUnlock()

	runs := make([][]record.Record, 0, len(oldTables))
	maxLevel := 0
	for _, tbl := range oldTables {
		recs, err := tbl.ReadAll()
		if err != nil {
			return err
		}
		runs = append(runs, recs)
		if tbl.Meta.Level > maxLevel {
			maxLevel = tbl.Meta.Level
		}
	}

	// Safe tombstone rule: since compactLocked merges ALL existing SSTables, no older
	// SSTable exists outside the compaction set, so tombstones can be dropped safely.
	merged := compaction.MergeKWay(runs, true)

	newMF := e.manifest.Clone()
	var newTables []*sstable.Table
	if len(merged) > 0 {
		newLevel := maxLevel + 1
		newPath := tablePath(e.cfg.Dir, nextID)
		meta, err := sstable.Write(nextID, newLevel, newPath, merged, e.cfg.BlockSize, e.cfg.BloomFPR)
		if err != nil {
			return err
		}
		newTbl, err := sstable.Open(newPath, nextID, newLevel)
		if err != nil {
			return err
		}
		newMF.NextTableID = nextID + 1
		newMF.Tables = []sstable.Meta{meta}
		newTables = []*sstable.Table{newTbl}
	} else {
		newMF.Tables = nil
	}

	if err := newMF.Save(e.cfg.Dir); err != nil {
		for _, nt := range newTables {
			_ = nt.Close()
			_ = os.Remove(nt.Path)
		}
		return err
	}

	e.stateMu.Lock()
	e.manifest = newMF
	e.tables = newTables
	e.compactionCount++
	e.stateMu.Unlock()

	// Remove obsolete SSTables strictly AFTER atomic manifest update.
	for _, old := range oldTables {
		_ = old.Close()
		_ = os.Remove(old.Path)
	}
	return nil
}

// reclaimWAL rewrites wal.log keeping only entries strictly newer than LastFlushedSeq.
func (e *Engine) reclaimWAL() error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	e.stateMu.RLock()
	lastFlushed := e.manifest.LastFlushedSeq
	if e.walFile == nil {
		e.stateMu.RUnlock()
		return nil
	}
	walPath := e.walFile.Path()
	e.stateMu.RUnlock()

	recs, _, _, err := wal.Replay(walPath, e.cfg.MaxKeySize, e.cfg.MaxValueSize)
	if err != nil {
		return err
	}
	var keep []record.Record
	for _, r := range recs {
		if r.Seq > lastFlushed {
			keep = append(keep, r)
		}
	}
	if len(keep) == len(recs) {
		return nil
	}

	tmpPath := walPath + ".tmp"
	tmpWAL, err := wal.Open(tmpPath, true, e.cfg.MaxKeySize, e.cfg.MaxValueSize)
	if err != nil {
		return err
	}
	if len(keep) > 0 {
		if err := tmpWAL.AppendBatch(keep); err != nil {
			_ = tmpWAL.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := tmpWAL.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := e.walFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, walPath); err != nil {
		return err
	}
	newWAL, err := wal.Open(walPath, e.cfg.Durability == DurabilitySync, e.cfg.MaxKeySize, e.cfg.MaxValueSize)
	if err != nil {
		return err
	}
	e.stateMu.Lock()
	e.walFile = newWAL
	e.stateMu.Unlock()
	return nil
}

// Snapshot returns the complete live key-value state as sorted PUT records.
func (e *Engine) Snapshot() ([]Record, error) {
	e.stateMu.RLock()
	active := e.mem
	imms := make([]immEntry, len(e.imms))
	copy(imms, e.imms)
	tables := make([]*sstable.Table, len(e.tables))
	copy(tables, e.tables)
	e.stateMu.RUnlock()

	var runs [][]record.Record
	runs = append(runs, active.SortedEntries())
	for i := len(imms) - 1; i >= 0; i-- {
		runs = append(runs, imms[i].mem.SortedEntries())
	}
	for _, tbl := range tables {
		recs, err := tbl.ReadAll()
		if err != nil {
			return nil, err
		}
		runs = append(runs, recs)
	}
	return compaction.MergeKWay(runs, true), nil
}

// Restore replaces the engine's live state with the provided snapshot records.
func (e *Engine) Restore(records []Record) error {
	e.flushMu.Lock()
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	defer e.flushMu.Unlock()

	e.stateMu.Lock()
	oldTables := e.tables
	e.tables = nil
	e.imms = nil
	e.mem = memtable.New()
	var maxSeq uint64
	for _, r := range records {
		if r.Op == OpPut {
			e.mem.Apply(r)
		}
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
	}
	e.seq = maxSeq
	e.manifest = &manifest.Manifest{Version: 1, NextTableID: e.manifest.NextTableID, LastFlushedSeq: 0}
	e.stateMu.Unlock()

	for _, old := range oldTables {
		_ = old.Close()
		_ = os.Remove(old.Path)
	}
	if e.cfg.Durability != DurabilityNone {
		if err := e.manifest.Save(e.cfg.Dir); err != nil {
			return err
		}
		if e.walFile != nil {
			if err := e.walFile.Truncate(0); err != nil {
				return err
			}
			if len(records) > 0 {
				if err := e.walFile.AppendBatch(records); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Stats returns a point-in-time snapshot of engine counters.
func (e *Engine) Stats() Stats {
	e.stateMu.RLock()
	defer e.stateMu.RUnlock()
	var walBytes int64
	if e.walFile != nil {
		walBytes = e.walFile.Size()
	}
	return Stats{
		Sequence:        e.seq,
		MemTableBytes:   e.mem.SizeBytes(),
		MemTableKeys:    e.mem.Len(),
		ImmutableCount:  len(e.imms),
		SSTableCount:    len(e.tables),
		WALBytes:        walBytes,
		LastFlushedSeq:  e.manifest.LastFlushedSeq,
		FlushCount:      e.flushCount,
		CompactionCount: e.compactionCount,
		Durability:      e.cfg.Durability,
		TruncatedTail:   e.truncatedTail,
	}
}

// Close stops background flushing and closes WAL and SSTable file handles.
func (e *Engine) Close() error {
	e.writeMu.Lock()
	e.stateMu.Lock()
	if e.closed {
		e.stateMu.Unlock()
		e.writeMu.Unlock()
		return nil
	}
	e.closed = true
	close(e.flushCh)
	e.stateMu.Unlock()
	e.writeMu.Unlock()

	<-e.flushDone

	e.stateMu.Lock()
	wf := e.walFile
	tables := e.tables
	e.tables = nil
	e.stateMu.Unlock()

	var firstErr error
	for _, tbl := range tables {
		if err := tbl.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if wf != nil {
		if err := wf.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
