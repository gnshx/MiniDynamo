package memtable

import (
	"sort"
	"sync"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

// Entry holds the newest version of a key stored inside a MemTable.
type Entry struct {
	Seq   uint64
	Op    record.OpType
	Value []byte
}

// MemTable is a concurrent, versioned in-memory key-value map supporting tombstones.
// Keys are sorted on flush via SortedEntries().
type MemTable struct {
	mu      sync.RWMutex
	entries map[string]Entry
	bytes   int64
}

// New creates an empty MemTable.
func New() *MemTable {
	return &MemTable{
		entries: make(map[string]Entry),
	}
}

// Apply inserts or overwrites key if rec.Seq is newer than (or equal to) the existing entry.
func (m *MemTable) Apply(rec record.Record) {
	m.mu.Lock()
	defer m.mu.Unlock()

	k := string(rec.Key)
	var val []byte
	if rec.Op == record.OpPut {
		val = record.CloneBytes(rec.Value)
	}
	if prev, ok := m.entries[k]; ok {
		if rec.Seq < prev.Seq {
			return
		}
		m.bytes -= int64(len(prev.Value))
		m.bytes += int64(len(val))
		m.entries[k] = Entry{Seq: rec.Seq, Op: rec.Op, Value: val}
		return
	}
	m.entries[k] = Entry{Seq: rec.Seq, Op: rec.Op, Value: val}
	m.bytes += int64(len(k) + len(val) + 16)
}

// Get returns (entry, true) if key exists in this MemTable (even if it is a tombstone).
func (m *MemTable) Get(key []byte) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	e, ok := m.entries[string(key)]
	if !ok {
		return Entry{}, false
	}
	return Entry{Seq: e.Seq, Op: e.Op, Value: record.CloneBytes(e.Value)}, true
}

// SizeBytes returns the approximate memory footprint of the MemTable.
func (m *MemTable) SizeBytes() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}

// Len returns the number of distinct keys (including tombstones) in the MemTable.
func (m *MemTable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.entries)
}

// SortedEntries returns all records (including tombstones) sorted by key ascending.
func (m *MemTable) SortedEntries() []record.Record {
	m.mu.RLock()
	defer m.mu.RUnlock()

	keys := make([]string, 0, len(m.entries))
	for k := range m.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]record.Record, 0, len(keys))
	for _, k := range keys {
		e := m.entries[k]
		out = append(out, record.Record{
			Seq:   e.Seq,
			Op:    e.Op,
			Key:   []byte(k),
			Value: record.CloneBytes(e.Value),
		})
	}
	return out
}
