package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	cases := []record.Record{
		{Seq: 1, Op: record.OpPut, Key: []byte("user-1"), Value: []byte("Ganesh")},
		{Seq: 2, Op: record.OpPut, Key: []byte("empty-val"), Value: []byte{}},
		{Seq: 3, Op: record.OpDelete, Key: []byte("user-1"), Value: nil},
	}
	for _, tc := range cases {
		raw, err := EncodeRecord(tc)
		if err != nil {
			t.Fatalf("EncodeRecord(%+v): %v", tc, err)
		}
		got, n, err := DecodeRecord(raw, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
		if err != nil {
			t.Fatalf("DecodeRecord(%+v): %v", tc, err)
		}
		if n != len(raw) {
			t.Fatalf("consumed=%d want=%d", n, len(raw))
		}
		if got.Seq != tc.Seq || got.Op != tc.Op || string(got.Key) != string(tc.Key) || string(got.Value) != string(tc.Value) {
			t.Fatalf("mismatch got=%+v want=%+v", got, tc)
		}
	}
}

func TestReplayTruncatedTailVsMidCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := Open(path, true, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
	if err != nil {
		t.Fatal(err)
	}
	r1 := record.Record{Seq: 1, Op: record.OpPut, Key: []byte("k1"), Value: []byte("v1")}
	r2 := record.Record{Seq: 2, Op: record.OpPut, Key: []byte("k2"), Value: []byte("value-two")}
	if err := w.Append(r1); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(r2); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	r1Bytes, _ := EncodeRecord(r1)

	// 1. Cut inside trailing record header, payload, and CRC -> safely recover r1 with truncated=true.
	for _, cut := range []int{len(r1Bytes) + 5, len(full) - 6, len(full) - 1} {
		truncPath := filepath.Join(dir, "trunc.log")
		if err := os.WriteFile(truncPath, full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		recs, validOff, truncated, err := Replay(truncPath, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
		if err != nil {
			t.Fatalf("cut=%d unexpected err: %v", cut, err)
		}
		if !truncated || len(recs) != 1 || validOff != int64(len(r1Bytes)) {
			t.Fatalf("cut=%d got len=%d truncated=%v validOff=%d want 1,true,%d", cut, len(recs), truncated, validOff, len(r1Bytes))
		}
	}

	// 2. Flip a byte inside r1 (mid-log corruption) -> MUST return ErrCorruptWAL!
	corrupt := append([]byte(nil), full...)
	corrupt[HeaderSize] ^= 0xFF
	corruptPath := filepath.Join(dir, "corrupt.log")
	if err := os.WriteFile(corruptPath, corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := Replay(corruptPath, record.DefaultMaxKeySize, record.DefaultMaxValueSize); !errors.Is(err, record.ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL on flipped byte, got %v", err)
	}

	// 3. Invalid magic byte -> ErrCorruptWAL.
	badMagic := append([]byte(nil), full...)
	badMagic[0] = 0x00
	badMagicPath := filepath.Join(dir, "magic.log")
	if err := os.WriteFile(badMagicPath, badMagic, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := Replay(badMagicPath, record.DefaultMaxKeySize, record.DefaultMaxValueSize); !errors.Is(err, record.ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL on bad magic, got %v", err)
	}
}

func FuzzDecodeRecord(f *testing.F) {
	seed, _ := EncodeRecord(record.Record{Seq: 42, Op: record.OpPut, Key: []byte("abc"), Value: []byte("xyz")})
	f.Add(seed)
	f.Add([]byte("MDWL\x01\x01"))
	f.Fuzz(func(t *testing.T, data []byte) {
		// Must never panic on arbitrary bytes.
		_, _, _ = DecodeRecord(data, record.DefaultMaxKeySize, record.DefaultMaxValueSize)
	})
}
