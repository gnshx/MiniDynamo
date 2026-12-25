package record

import "errors"

// OpType identifies a mutation stored in the WAL, MemTable, or SSTable.
type OpType uint8

const (
	OpPut    OpType = 1
	OpDelete OpType = 2
)

// DurabilityMode controls how aggressively mutations are flushed to stable storage.
type DurabilityMode string

const (
	DurabilitySync  DurabilityMode = "sync"
	DurabilityAsync DurabilityMode = "async"
	DurabilityNone  DurabilityMode = "none"
)

const (
	DefaultMaxKeySize       = 4 * 1024        // 4 KiB
	DefaultMaxValueSize     = 1 * 1024 * 1024 // 1 MiB
	DefaultMemTableMaxBytes = 4 * 1024 * 1024 // 4 MiB
)

var (
	ErrNotFound       = errors.New("key not found")
	ErrKeyEmpty       = errors.New("key cannot be empty")
	ErrKeyTooLarge    = errors.New("key exceeds maximum size")
	ErrValueTooLarge  = errors.New("value exceeds maximum size")
	ErrCorruptWAL     = errors.New("corrupt WAL record")
	ErrCorruptSSTable = errors.New("corrupt SSTable")
	ErrClosed         = errors.New("storage engine is closed")
	ErrInvalidOp      = errors.New("invalid operation")
)

// Record represents a single versioned mutation.
type Record struct {
	Seq   uint64
	Op    OpType
	Key   []byte
	Value []byte
}

// BatchOp describes one operation inside an atomic Batch mutation.
type BatchOp struct {
	Op    OpType
	Key   []byte
	Value []byte
}

// CloneBytes returns a detached copy of b (nil stays nil).
func CloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}
