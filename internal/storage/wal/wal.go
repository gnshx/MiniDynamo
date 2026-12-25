package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

const (
	Magic         uint32 = 0x4D44574C // "MDWL" single record frame
	BatchMagic    uint32 = 0x4D444254 // "MDBT" atomic multi-record batch envelope
	FormatVersion uint8  = 0x01
	HeaderSize           = 4 + 1 + 1 + 8 + 4 + 4 // 22 bytes
	BatchHdrSize         = 4 + 1 + 4 + 4         // magic + version + count + payload_len = 13 bytes
	CRCSize              = 4
)

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
	// ErrTruncated indicates an incomplete trailing frame caused by a mid-write crash.
	ErrTruncated = errors.New("truncated WAL record")
)

// EncodeRecord serializes a single Record into a CRC32C-protected binary frame.
func EncodeRecord(rec record.Record) ([]byte, error) {
	if rec.Op != record.OpPut && rec.Op != record.OpDelete {
		return nil, fmt.Errorf("%w: %d", record.ErrInvalidOp, rec.Op)
	}
	if len(rec.Key) == 0 {
		return nil, record.ErrKeyEmpty
	}
	val := rec.Value
	if rec.Op == record.OpDelete {
		val = nil
	}
	totalLen := HeaderSize + len(rec.Key) + len(val) + CRCSize
	buf := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], Magic)
	buf[4] = FormatVersion
	buf[5] = uint8(rec.Op)
	binary.LittleEndian.PutUint64(buf[6:14], rec.Seq)
	binary.LittleEndian.PutUint32(buf[14:18], uint32(len(rec.Key)))
	binary.LittleEndian.PutUint32(buf[18:22], uint32(len(val)))
	copy(buf[HeaderSize:HeaderSize+len(rec.Key)], rec.Key)
	copy(buf[HeaderSize+len(rec.Key):HeaderSize+len(rec.Key)+len(val)], val)
	checksum := crc32.Checksum(buf[:totalLen-CRCSize], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[totalLen-CRCSize:], checksum)
	return buf, nil
}

// EncodeBatch wraps 2+ records in a single CRC32C-protected MDBT envelope for crash atomicity.
// For a 1-record batch, emits a standard MDWL frame.
func EncodeBatch(recs []record.Record) ([]byte, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	if len(recs) == 1 {
		return EncodeRecord(recs[0])
	}
	var payload []byte
	for _, rec := range recs {
		frame, err := EncodeRecord(rec)
		if err != nil {
			return nil, err
		}
		payload = append(payload, frame...)
	}
	totalLen := BatchHdrSize + len(payload) + CRCSize
	buf := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], BatchMagic)
	buf[4] = FormatVersion
	binary.LittleEndian.PutUint32(buf[5:9], uint32(len(recs)))
	binary.LittleEndian.PutUint32(buf[9:13], uint32(len(payload)))
	copy(buf[BatchHdrSize:BatchHdrSize+len(payload)], payload)
	crc := crc32.Checksum(buf[:totalLen-CRCSize], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[totalLen-CRCSize:], crc)
	return buf, nil
}

// DecodeRecord decodes one MDWL binary frame from data.
// Returns (record, bytesConsumed, error).
// Returns ErrTruncated when data ends mid-frame; returns ErrCorruptWAL on any structural or CRC error.
func DecodeRecord(data []byte, maxKeySize, maxValueSize int) (record.Record, int, error) {
	if len(data) < HeaderSize {
		return record.Record{}, 0, ErrTruncated
	}
	magic := binary.LittleEndian.Uint32(data[0:4])
	if magic != Magic {
		return record.Record{}, 0, fmt.Errorf("%w: invalid magic 0x%x", record.ErrCorruptWAL, magic)
	}
	ver := data[4]
	if ver != FormatVersion {
		return record.Record{}, 0, fmt.Errorf("%w: unsupported version %d", record.ErrCorruptWAL, ver)
	}
	op := record.OpType(data[5])
	if op != record.OpPut && op != record.OpDelete {
		return record.Record{}, 0, fmt.Errorf("%w: invalid op %d", record.ErrCorruptWAL, op)
	}
	seq := binary.LittleEndian.Uint64(data[6:14])
	keyLen := binary.LittleEndian.Uint32(data[14:18])
	valLen := binary.LittleEndian.Uint32(data[18:22])
	if keyLen == 0 || (maxKeySize > 0 && int(keyLen) > maxKeySize) {
		return record.Record{}, 0, fmt.Errorf("%w: invalid key_len %d", record.ErrCorruptWAL, keyLen)
	}
	if maxValueSize > 0 && int(valLen) > maxValueSize {
		return record.Record{}, 0, fmt.Errorf("%w: invalid val_len %d", record.ErrCorruptWAL, valLen)
	}
	if op == record.OpDelete && valLen != 0 {
		return record.Record{}, 0, fmt.Errorf("%w: delete record must have empty value, got %d", record.ErrCorruptWAL, valLen)
	}
	totalLen := HeaderSize + int(keyLen) + int(valLen) + CRCSize
	if totalLen < HeaderSize+CRCSize || len(data) < totalLen {
		return record.Record{}, 0, ErrTruncated
	}
	storedCRC := binary.LittleEndian.Uint32(data[totalLen-CRCSize : totalLen])
	computedCRC := crc32.Checksum(data[:totalLen-CRCSize], castagnoliTable)
	if storedCRC != computedCRC {
		return record.Record{}, 0, fmt.Errorf("%w: crc mismatch stored=0x%x computed=0x%x", record.ErrCorruptWAL, storedCRC, computedCRC)
	}
	key := record.CloneBytes(data[HeaderSize : HeaderSize+int(keyLen)])
	var val []byte
	if valLen > 0 {
		val = record.CloneBytes(data[HeaderSize+int(keyLen) : HeaderSize+int(keyLen)+int(valLen)])
	}
	return record.Record{Seq: seq, Op: op, Key: key, Value: val}, totalLen, nil
}

// DecodeFrame decodes either a single MDWL record or an atomic MDBT batch envelope.
// A truncated MDBT batch returns ErrTruncated so recovery applies all records or none.
func DecodeFrame(data []byte, maxKeySize, maxValueSize int) ([]record.Record, int, error) {
	if len(data) < 4 {
		return nil, 0, ErrTruncated
	}
	magic := binary.LittleEndian.Uint32(data[0:4])
	if magic == Magic {
		r, n, err := DecodeRecord(data, maxKeySize, maxValueSize)
		if err != nil {
			return nil, 0, err
		}
		return []record.Record{r}, n, nil
	}
	if magic != BatchMagic {
		return nil, 0, fmt.Errorf("%w: invalid magic 0x%x", record.ErrCorruptWAL, magic)
	}
	if len(data) < BatchHdrSize {
		return nil, 0, ErrTruncated
	}
	ver := data[4]
	if ver != FormatVersion {
		return nil, 0, fmt.Errorf("%w: unsupported batch version %d", record.ErrCorruptWAL, ver)
	}
	count := binary.LittleEndian.Uint32(data[5:9])
	payloadLen := binary.LittleEndian.Uint32(data[9:13])
	if count == 0 {
		return nil, 0, fmt.Errorf("%w: empty batch frame", record.ErrCorruptWAL)
	}
	totalLen := BatchHdrSize + int(payloadLen) + CRCSize
	if totalLen < BatchHdrSize+CRCSize || uint64(totalLen) != uint64(BatchHdrSize)+uint64(payloadLen)+uint64(CRCSize) {
		return nil, 0, fmt.Errorf("%w: batch payload overflow", record.ErrCorruptWAL)
	}
	if len(data) < totalLen {
		return nil, 0, ErrTruncated
	}
	storedCRC := binary.LittleEndian.Uint32(data[totalLen-CRCSize : totalLen])
	computedCRC := crc32.Checksum(data[:totalLen-CRCSize], castagnoliTable)
	if storedCRC != computedCRC {
		return nil, 0, fmt.Errorf("%w: batch crc mismatch stored=0x%x computed=0x%x", record.ErrCorruptWAL, storedCRC, computedCRC)
	}

	payload := data[BatchHdrSize : BatchHdrSize+int(payloadLen)]
	recs := make([]record.Record, 0, count)
	off := 0
	for off < len(payload) {
		r, n, err := DecodeRecord(payload[off:], maxKeySize, maxValueSize)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: corrupt inner batch record: %v", record.ErrCorruptWAL, err)
		}
		recs = append(recs, r)
		off += n
	}
	if uint32(len(recs)) != count {
		return nil, 0, fmt.Errorf("%w: batch count mismatch got=%d header=%d", record.ErrCorruptWAL, len(recs), count)
	}
	return recs, totalLen, nil
}

// Replay reads all complete valid records/batches from path.
// Incomplete trailing frames (single record OR partial MDBT batch) are dropped atomically.
// Any corruption inside a complete frame returns ErrCorruptWAL loudly.
func Replay(path string, maxKeySize, maxValueSize int) ([]record.Record, int64, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, false, nil
		}
		return nil, 0, false, err
	}
	var records []record.Record
	offset := 0
	for offset < len(data) {
		frameRecs, n, err := DecodeFrame(data[offset:], maxKeySize, maxValueSize)
		if err != nil {
			if errors.Is(err, ErrTruncated) {
				return records, int64(offset), true, nil
			}
			return nil, int64(offset), false, fmt.Errorf("%w at offset %d: %v", record.ErrCorruptWAL, offset, err)
		}
		records = append(records, frameRecs...)
		offset += n
	}
	return records, int64(offset), false, nil
}

// WAL is an append-only durable write-ahead log file.
type WAL struct {
	mu           sync.Mutex
	path         string
	file         *os.File
	syncOnWrite  bool
	maxKeySize   int
	maxValueSize int
	size         int64
	closed       bool
}

// Open opens or creates a WAL file at path, positioned at the end for appends.
func Open(path string, syncOnWrite bool, maxKeySize, maxValueSize int) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &WAL{
		path:         path,
		file:         f,
		syncOnWrite:  syncOnWrite,
		maxKeySize:   maxKeySize,
		maxValueSize: maxValueSize,
		size:         info.Size(),
	}, nil
}

// Path returns the WAL file path.
func (w *WAL) Path() string { return w.path }

// Size returns the current byte size of the WAL file.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Append writes a single record to the WAL and fsyncs if syncOnWrite is enabled.
func (w *WAL) Append(rec record.Record) error {
	return w.AppendBatch([]record.Record{rec})
}

// AppendBatch writes 1 record (MDWL) or 2+ records (atomic MDBT envelope) in one Write call.
func (w *WAL) AppendBatch(recs []record.Record) error {
	if len(recs) == 0 {
		return nil
	}
	for _, rec := range recs {
		if len(rec.Key) == 0 {
			return record.ErrKeyEmpty
		}
		if w.maxKeySize > 0 && len(rec.Key) > w.maxKeySize {
			return record.ErrKeyTooLarge
		}
		if w.maxValueSize > 0 && len(rec.Value) > w.maxValueSize {
			return record.ErrValueTooLarge
		}
	}
	combined, err := EncodeBatch(recs)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return record.ErrClosed
	}
	n, err := w.file.Write(combined)
	if err != nil {
		return err
	}
	if n != len(combined) {
		return io.ErrShortWrite
	}
	if w.syncOnWrite {
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	w.size += int64(n)
	return nil
}

// Sync flushes OS page cache buffers to durable storage.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return record.ErrClosed
	}
	return w.file.Sync()
}

// Truncate resizes the WAL file to offset, fsyncs, and seeks to offset.
func (w *WAL) Truncate(offset int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return record.ErrClosed
	}
	if err := w.file.Truncate(offset); err != nil {
		return err
	}
	if _, err := w.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.size = offset
	return nil
}

// Close closes the underlying WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	return w.file.Close()
}
