package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/gnshx/MiniDynamo/internal/storage/memtable"
	"github.com/gnshx/MiniDynamo/internal/storage/wal"
)

// Config configures the custom single-node storage engine.
type Config struct {
	Dir              string
	Durability       DurabilityMode
	MemTableMaxBytes int64
	MaxKeySize       int
	MaxValueSize     int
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
}

// Stats exposes runtime storage metrics.
type Stats struct {
	Sequence      uint64         `json:"sequence"`
	MemTableBytes int64          `json:"memtable_bytes"`
	MemTableKeys  int            `json:"memtable_keys"`
	WALBytes      int64          `json:"wal_bytes"`
	Durability    DurabilityMode `json:"durability"`
	TruncatedTail bool           `json:"truncated_tail_on_recovery"`
}

// Engine is MiniDynamo's custom persistent KV storage engine.
// Phase 1 provides concurrent PUT/GET/DELETE/Batch, monotonic sequence numbers,
// tombstones, CRC32C binary WAL, and crash recovery.
type Engine struct {
	cfg Config

	writeMu sync.Mutex // serializes sequence allocation + WAL append
	stateMu sync.RWMutex

	mem           *memtable.MemTable
	walFile       *wal.WAL
	seq           uint64
	closed        bool
	truncatedTail bool
}

// Open initializes the storage directory, replays the WAL, and returns a ready Engine.
func Open(cfg Config) (*Engine, error) {
	cfg.applyDefaults()
	if cfg.Durability != DurabilitySync && cfg.Durability != DurabilityAsync && cfg.Durability != DurabilityNone {
		return nil, fmt.Errorf("invalid durability mode: %s", cfg.Durability)
	}
	if cfg.Dir == "" && cfg.Durability != DurabilityNone {
		return nil, fmt.Errorf("storage directory is required when durability=%s", cfg.Durability)
	}

	mem := memtable.New()
	var maxSeq uint64
	var wf *wal.WAL
	var truncated bool

	if cfg.Durability != DurabilityNone {
		if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
			return nil, err
		}
		walPath := filepath.Join(cfg.Dir, "wal.log")
		recs, validOffset, wasTruncated, err := wal.Replay(walPath, cfg.MaxKeySize, cfg.MaxValueSize)
		if err != nil {
			return nil, err
		}
		truncated = wasTruncated
		for _, r := range recs {
			mem.Apply(r)
			if r.Seq > maxSeq {
				maxSeq = r.Seq
			}
		}
		syncOnWrite := cfg.Durability == DurabilitySync
		wf, err = wal.Open(walPath, syncOnWrite, cfg.MaxKeySize, cfg.MaxValueSize)
		if err != nil {
			return nil, err
		}
		if wasTruncated {
			if err := wf.Truncate(validOffset); err != nil {
				_ = wf.Close()
				return nil, err
			}
		}
	}

	return &Engine{
		cfg:           cfg,
		mem:           mem,
		walFile:       wf,
		seq:           maxSeq,
		truncatedTail: truncated,
	}, nil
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
		recs[i] = Record{
			Seq:   nextSeq,
			Op:    op.Op,
			Key:   op.Key,
			Value: val,
		}
	}

	// 1. WAL first (propagate errors before modifying in-memory state).
	if e.walFile != nil {
		if err := e.walFile.AppendBatch(recs); err != nil {
			return 0, err
		}
	}

	// 2. Apply to active MemTable.
	e.stateMu.Lock()
	for _, r := range recs {
		e.mem.Apply(r)
	}
	e.seq = nextSeq
	e.stateMu.Unlock()
	return nextSeq, nil
}

// Get returns a detached copy of value and its sequence number, or ErrNotFound.
func (e *Engine) Get(key []byte) ([]byte, uint64, error) {
	if len(key) == 0 {
		return nil, 0, ErrKeyEmpty
	}
	e.stateMu.RLock()
	if e.closed {
		e.stateMu.RUnlock()
		return nil, 0, ErrClosed
	}
	mem := e.mem
	e.stateMu.RUnlock()

	entry, ok := mem.Get(key)
	if !ok || entry.Op == OpDelete {
		return nil, 0, ErrNotFound
	}
	return entry.Value, entry.Seq, nil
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
		Sequence:      e.seq,
		MemTableBytes: e.mem.SizeBytes(),
		MemTableKeys:  e.mem.Len(),
		WALBytes:      walBytes,
		Durability:    e.cfg.Durability,
		TruncatedTail: e.truncatedTail,
	}
}

// Close closes the underlying WAL file.
func (e *Engine) Close() error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	e.stateMu.Lock()
	if e.closed {
		e.stateMu.Unlock()
		return nil
	}
	e.closed = true
	wf := e.walFile
	e.stateMu.Unlock()
	if wf != nil {
		return wf.Close()
	}
	return nil
}
