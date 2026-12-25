package sstable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"

	"github.com/gnshx/MiniDynamo/internal/storage/bloom"
	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

const (
	FooterMagic      uint32 = 0x4D445354 // "MDST"
	FooterSize              = 64
	DefaultBlockSize        = 4 * 1024
	DefaultBloomFPR         = 0.01
	entryHeaderSize         = 8 + 1 + 4 + 4 // seq + op + key_len + val_len
	crcSize                 = 4
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// IndexEntry points to the start of one checksummed data block.
type IndexEntry struct {
	FirstKey []byte
	Offset   uint64
	Length   uint32
}

// Meta summarizes an SSTable for the manifest and read/compaction pruning.
type Meta struct {
	ID         uint64 `json:"id"`
	Level      int    `json:"level"`
	SizeBytes  int64  `json:"size_bytes"`
	MinKey     []byte `json:"min_key"`
	MaxKey     []byte `json:"max_key"`
	MinSeq     uint64 `json:"min_seq"`
	MaxSeq     uint64 `json:"max_seq"`
	EntryCount uint64 `json:"entry_count"`
}

// Table is an immutable, reference-counted SSTable reader backed by a sparse index,
// per-block CRC32C checksums, and an embedded Bloom filter.
// Concurrent readers call Retain()/Release() so compaction never closes or unlinks a file
// while a reader is still executing ReadAt().
type Table struct {
	Meta          Meta
	Path          string
	file          *os.File
	index         []IndexEntry
	filter        *bloom.Filter
	refs          atomic.Int64
	deleteOnClose atomic.Bool
}

// Write creates an SSTable atomically at path (write .tmp -> fsync -> rename -> dir fsync).
// records MUST already be sorted by (key ASC, seq DESC).
func Write(id uint64, level int, path string, records []record.Record, blockSize int, bloomFPR float64) (Meta, error) {
	if len(records) == 0 {
		return Meta{}, fmt.Errorf("cannot write empty SSTable")
	}
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	if bloomFPR <= 0 || bloomFPR >= 1 {
		bloomFPR = DefaultBloomFPR
	}

	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return Meta{}, err
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}

	bf := bloom.New(len(records), bloomFPR)
	var index []IndexEntry
	var blockBuf bytes.Buffer
	var firstKey []byte
	var offset uint64
	var minSeq, maxSeq uint64

	flushBlock := func() error {
		if blockBuf.Len() == 0 {
			return nil
		}
		payload := blockBuf.Bytes()
		crc := crc32.Checksum(payload, castagnoliTable)
		var crcBytes [4]byte
		binary.LittleEndian.PutUint32(crcBytes[:], crc)
		if _, err := f.Write(payload); err != nil {
			return err
		}
		if _, err := f.Write(crcBytes[:]); err != nil {
			return err
		}
		total := uint32(len(payload) + crcSize)
		index = append(index, IndexEntry{
			FirstKey: record.CloneBytes(firstKey),
			Offset:   offset,
			Length:   total,
		})
		offset += uint64(total)
		blockBuf.Reset()
		firstKey = nil
		return nil
	}

	for i, rec := range records {
		if i == 0 {
			minSeq, maxSeq = rec.Seq, rec.Seq
		} else {
			if rec.Seq < minSeq {
				minSeq = rec.Seq
			}
			if rec.Seq > maxSeq {
				maxSeq = rec.Seq
			}
		}
		bf.Add(rec.Key)
		if firstKey == nil {
			firstKey = rec.Key
		}
		var hdr [entryHeaderSize]byte
		binary.LittleEndian.PutUint64(hdr[0:8], rec.Seq)
		hdr[8] = uint8(rec.Op)
		binary.LittleEndian.PutUint32(hdr[9:13], uint32(len(rec.Key)))
		binary.LittleEndian.PutUint32(hdr[13:17], uint32(len(rec.Value)))
		blockBuf.Write(hdr[:])
		blockBuf.Write(rec.Key)
		blockBuf.Write(rec.Value)

		if blockBuf.Len() >= blockSize {
			if err := flushBlock(); err != nil {
				cleanup()
				return Meta{}, err
			}
		}
	}
	if err := flushBlock(); err != nil {
		cleanup()
		return Meta{}, err
	}

	// Sparse index section
	indexOffset := offset
	var idxBuf bytes.Buffer
	for _, ie := range index {
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(ie.FirstKey)))
		idxBuf.Write(lenBuf[:])
		idxBuf.Write(ie.FirstKey)
		var offLen [12]byte
		binary.LittleEndian.PutUint64(offLen[0:8], ie.Offset)
		binary.LittleEndian.PutUint32(offLen[8:12], ie.Length)
		idxBuf.Write(offLen[:])
	}
	if _, err := f.Write(idxBuf.Bytes()); err != nil {
		cleanup()
		return Meta{}, err
	}
	indexSize := uint64(idxBuf.Len())
	offset += indexSize

	// Bloom filter section
	bloomOffset := offset
	bloomBytes := bf.Marshal()
	if _, err := f.Write(bloomBytes); err != nil {
		cleanup()
		return Meta{}, err
	}
	bloomSize := uint64(len(bloomBytes))
	offset += bloomSize

	// 64-byte footer with magic and CRC32C
	var footer [FooterSize]byte
	binary.LittleEndian.PutUint64(footer[0:8], indexOffset)
	binary.LittleEndian.PutUint64(footer[8:16], indexSize)
	binary.LittleEndian.PutUint64(footer[16:24], bloomOffset)
	binary.LittleEndian.PutUint64(footer[24:32], bloomSize)
	binary.LittleEndian.PutUint64(footer[32:40], minSeq)
	binary.LittleEndian.PutUint64(footer[40:48], maxSeq)
	binary.LittleEndian.PutUint64(footer[48:56], uint64(len(records)))
	binary.LittleEndian.PutUint32(footer[56:60], FooterMagic)
	fCRC := crc32.Checksum(footer[:60], castagnoliTable)
	binary.LittleEndian.PutUint32(footer[60:64], fCRC)
	if _, err := f.Write(footer[:]); err != nil {
		cleanup()
		return Meta{}, err
	}
	offset += FooterSize

	if err := f.Sync(); err != nil {
		cleanup()
		return Meta{}, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return Meta{}, err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return Meta{}, err
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return Meta{}, err
	}

	return Meta{
		ID:         id,
		Level:      level,
		SizeBytes:  int64(offset),
		MinKey:     record.CloneBytes(records[0].Key),
		MaxKey:     record.CloneBytes(records[len(records)-1].Key),
		MinSeq:     minSeq,
		MaxSeq:     maxSeq,
		EntryCount: uint64(len(records)),
	}, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Open verifies the SSTable footer, loads its sparse index and Bloom filter.
func Open(path string, id uint64, level int) (*Table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if info.Size() < FooterSize {
		_ = f.Close()
		return nil, fmt.Errorf("%w: file too small (%d bytes)", record.ErrCorruptSSTable, info.Size())
	}

	var footer [FooterSize]byte
	if _, err := f.ReadAt(footer[:], info.Size()-FooterSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	magic := binary.LittleEndian.Uint32(footer[56:60])
	if magic != FooterMagic {
		_ = f.Close()
		return nil, fmt.Errorf("%w: bad footer magic 0x%x", record.ErrCorruptSSTable, magic)
	}
	storedCRC := binary.LittleEndian.Uint32(footer[60:64])
	computedCRC := crc32.Checksum(footer[:60], castagnoliTable)
	if storedCRC != computedCRC {
		_ = f.Close()
		return nil, fmt.Errorf("%w: footer crc mismatch", record.ErrCorruptSSTable)
	}

	indexOff := binary.LittleEndian.Uint64(footer[0:8])
	indexSize := binary.LittleEndian.Uint64(footer[8:16])
	bloomOff := binary.LittleEndian.Uint64(footer[16:24])
	bloomSize := binary.LittleEndian.Uint64(footer[24:32])
	minSeq := binary.LittleEndian.Uint64(footer[32:40])
	maxSeq := binary.LittleEndian.Uint64(footer[40:48])
	entryCount := binary.LittleEndian.Uint64(footer[48:56])

	dataEnd := uint64(info.Size() - FooterSize)
	if indexOff+indexSize > dataEnd || bloomOff+bloomSize > dataEnd || indexOff > bloomOff {
		_ = f.Close()
		return nil, fmt.Errorf("%w: invalid section offsets", record.ErrCorruptSSTable)
	}

	// Read sparse index
	idxBytes := make([]byte, indexSize)
	if _, err := f.ReadAt(idxBytes, int64(indexOff)); err != nil {
		_ = f.Close()
		return nil, err
	}
	var index []IndexEntry
	pos := 0
	for pos < len(idxBytes) {
		if pos+4 > len(idxBytes) {
			_ = f.Close()
			return nil, fmt.Errorf("%w: truncated index key len", record.ErrCorruptSSTable)
		}
		kLen := int(binary.LittleEndian.Uint32(idxBytes[pos : pos+4]))
		pos += 4
		if pos+kLen+12 > len(idxBytes) {
			_ = f.Close()
			return nil, fmt.Errorf("%w: truncated index entry", record.ErrCorruptSSTable)
		}
		fk := record.CloneBytes(idxBytes[pos : pos+kLen])
		pos += kLen
		bOff := binary.LittleEndian.Uint64(idxBytes[pos : pos+8])
		bLen := binary.LittleEndian.Uint32(idxBytes[pos+8 : pos+12])
		pos += 12
		if bOff+uint64(bLen) > indexOff {
			_ = f.Close()
			return nil, fmt.Errorf("%w: block out of range", record.ErrCorruptSSTable)
		}
		index = append(index, IndexEntry{FirstKey: fk, Offset: bOff, Length: bLen})
	}
	if len(index) == 0 {
		_ = f.Close()
		return nil, fmt.Errorf("%w: empty sparse index", record.ErrCorruptSSTable)
	}

	// Read bloom filter
	bloomBytes := make([]byte, bloomSize)
	if _, err := f.ReadAt(bloomBytes, int64(bloomOff)); err != nil {
		_ = f.Close()
		return nil, err
	}
	bf, err := bloom.Unmarshal(bloomBytes)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %v", record.ErrCorruptSSTable, err)
	}

	t := &Table{
		Meta: Meta{
			ID:         id,
			Level:      level,
			SizeBytes:  info.Size(),
			MinKey:     record.CloneBytes(index[0].FirstKey),
			MinSeq:     minSeq,
			MaxSeq:     maxSeq,
			EntryCount: entryCount,
		},
		Path:   path,
		file:   f,
		index:  index,
		filter: bf,
	}
	// Populate MaxKey from the final block.
	lastRecs, err := t.readBlock(index[len(index)-1])
	if err != nil || len(lastRecs) == 0 {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: empty final block", record.ErrCorruptSSTable)
	}
	t.Meta.MaxKey = record.CloneBytes(lastRecs[len(lastRecs)-1].Key)
	t.refs.Store(1)
	return t, nil
}

// Retain increments the reference count for an active reader or compaction job.
func (t *Table) Retain() {
	t.refs.Add(1)
}

// MarkDeleteOnClose schedules the SSTable file to be unlinked once the final reference drops.
func (t *Table) MarkDeleteOnClose() {
	t.deleteOnClose.Store(true)
}

// Release decrements the reference count; closes (and optionally deletes) the file at zero.
func (t *Table) Release() error {
	if t.refs.Add(-1) != 0 {
		return nil
	}
	var err error
	if t.file != nil {
		err = t.file.Close()
	}
	if t.deleteOnClose.Load() {
		_ = os.Remove(t.Path)
	}
	return err
}

func (t *Table) readBlock(ie IndexEntry) ([]record.Record, error) {
	if ie.Length < crcSize {
		return nil, fmt.Errorf("%w: block shorter than CRC", record.ErrCorruptSSTable)
	}
	buf := make([]byte, ie.Length)
	if _, err := t.file.ReadAt(buf, int64(ie.Offset)); err != nil && err != io.EOF {
		return nil, err
	}
	payload := buf[:len(buf)-crcSize]
	storedCRC := binary.LittleEndian.Uint32(buf[len(buf)-crcSize:])
	computedCRC := crc32.Checksum(payload, castagnoliTable)
	if storedCRC != computedCRC {
		return nil, fmt.Errorf("%w: block crc mismatch at offset %d", record.ErrCorruptSSTable, ie.Offset)
	}

	var out []record.Record
	pos := 0
	for pos < len(payload) {
		if pos+entryHeaderSize > len(payload) {
			return nil, fmt.Errorf("%w: truncated block entry header", record.ErrCorruptSSTable)
		}
		seq := binary.LittleEndian.Uint64(payload[pos : pos+8])
		op := record.OpType(payload[pos+8])
		kLen := int(binary.LittleEndian.Uint32(payload[pos+9 : pos+13]))
		vLen := int(binary.LittleEndian.Uint32(payload[pos+13 : pos+17]))
		pos += entryHeaderSize
		if pos+kLen+vLen > len(payload) {
			return nil, fmt.Errorf("%w: truncated block entry body", record.ErrCorruptSSTable)
		}
		k := record.CloneBytes(payload[pos : pos+kLen])
		pos += kLen
		var v []byte
		if vLen > 0 {
			v = record.CloneBytes(payload[pos : pos+vLen])
		}
		pos += vLen
		out = append(out, record.Record{Seq: seq, Op: op, Key: k, Value: v})
	}
	return out, nil
}

// Get searches the SSTable for key (Bloom filter -> key range -> binary search sparse index -> block CRC verify).
// Returns (record, true, nil) on hit (may be OpDelete tombstone), (zero, false, nil) on miss.
func (t *Table) Get(key []byte) (record.Record, bool, error) {
	if bytes.Compare(key, t.Meta.MinKey) < 0 || bytes.Compare(key, t.Meta.MaxKey) > 0 {
		return record.Record{}, false, nil
	}
	if !t.filter.MayContain(key) {
		return record.Record{}, false, nil
	}
	// Find the last index entry whose FirstKey <= key.
	pos := sort.Search(len(t.index), func(i int) bool {
		return bytes.Compare(t.index[i].FirstKey, key) > 0
	}) - 1
	if pos < 0 {
		return record.Record{}, false, nil
	}
	recs, err := t.readBlock(t.index[pos])
	if err != nil {
		return record.Record{}, false, err
	}
	for _, r := range recs {
		cmp := bytes.Compare(r.Key, key)
		if cmp == 0 {
			return r, true, nil
		}
		if cmp > 0 {
			break
		}
	}
	return record.Record{}, false, nil
}

// ReadAll reads and CRC-verifies every record in sorted order (used for compaction).
func (t *Table) ReadAll() ([]record.Record, error) {
	var all []record.Record
	for _, ie := range t.index {
		recs, err := t.readBlock(ie)
		if err != nil {
			return nil, err
		}
		all = append(all, recs...)
	}
	return all, nil
}

// Close closes the underlying file handle directly (prefer Release for ref-counted ownership).
func (t *Table) Close() error {
	if t.file == nil {
		return nil
	}
	t.refs.Store(0)
	err := t.file.Close()
	if t.deleteOnClose.Load() {
		_ = os.Remove(t.Path)
	}
	return err
}
