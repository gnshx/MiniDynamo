package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

func TestBatchAtomicityAtEveryByteBoundary(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "batch.wal")

	base := record.Record{Seq: 1, Op: record.OpPut, Key: []byte("committed"), Value: []byte("v1")}
	batch := []record.Record{
		{Seq: 2, Op: record.OpPut, Key: []byte("b1"), Value: []byte("one")},
		{Seq: 3, Op: record.OpPut, Key: []byte("b2"), Value: []byte("two-payload")},
		{Seq: 4, Op: record.OpDelete, Key: []byte("committed")},
	}

	baseBytes, err := EncodeRecord(base)
	if err != nil {
		t.Fatal(err)
	}
	batchBytes, err := EncodeBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	full := append(append([]byte(nil), baseBytes...), batchBytes...)

	// Truncate at EVERY byte boundary inside the MDBT batch envelope:
	// recovery MUST return ONLY [base] (0 records from the batch), never a partial batch!
	for cut := len(baseBytes) + 1; cut < len(full); cut++ {
		truncPath := filepath.Join(dir, "trunc_batch.wal")
		if err := os.WriteFile(truncPath, full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		recs, validOff, truncated, err := Replay(truncPath, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
		if err != nil {
			t.Fatalf("cut=%d unexpected err: %v", cut, err)
		}
		if !truncated || validOff != int64(len(baseBytes)) {
			t.Fatalf("cut=%d want truncated=true validOff=%d got truncated=%v validOff=%d", cut, len(baseBytes), truncated, validOff)
		}
		if len(recs) != 1 || string(recs[0].Key) != "committed" {
			t.Fatalf("ATOMICITY VIOLATION at cut=%d: recovered %d records %+v", cut, len(recs), recs)
		}
	}

	// Complete file recovers ALL 4 records atomically.
	if err := os.WriteFile(path, full, 0o644); err != nil {
		t.Fatal(err)
	}
	recs, _, truncated, err := Replay(path, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
	if err != nil || truncated || len(recs) != 4 {
		t.Fatalf("full replay got len=%d truncated=%v err=%v want 4,false,nil", len(recs), truncated, err)
	}

	// Flip a byte inside the batch payload -> ErrCorruptWAL (never silently dropped).
	corrupt := append([]byte(nil), full...)
	corrupt[len(baseBytes)+BatchHdrSize+10] ^= 0x55
	corruptPath := filepath.Join(dir, "corrupt_batch.wal")
	if err := os.WriteFile(corruptPath, corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := Replay(corruptPath, record.DefaultMaxKeySize, record.DefaultMaxValueSize); !errors.Is(err, record.ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL on corrupted batch, got %v", err)
	}
}

func FuzzDecodeFrame(f *testing.F) {
	b, _ := EncodeBatch([]record.Record{
		{Seq: 1, Op: record.OpPut, Key: []byte("k1"), Value: []byte("v1")},
		{Seq: 2, Op: record.OpDelete, Key: []byte("k2")},
	})
	f.Add(b)
	f.Add([]byte("MDBT\x01"))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _ = DecodeFrame(data, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
	})
}
