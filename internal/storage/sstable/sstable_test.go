package sstable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

func TestSSTableWriteReadAndCorruptionDetection(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "000001.sst")
	var recs []record.Record
	for i := 0; i < 200; i++ {
		recs = append(recs, record.Record{
			Seq:   uint64(i + 1),
			Op:    record.OpPut,
			Key:   []byte(fmt.Sprintf("key-%04d", i)),
			Value: []byte(fmt.Sprintf("value-payload-%04d", i)),
		})
	}
	meta, err := Write(1, 0, path, recs, 512, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	if meta.EntryCount != 200 {
		t.Fatalf("entry count=%d want=200", meta.EntryCount)
	}

	tbl, err := Open(path, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		got, ok, err := tbl.Get([]byte(fmt.Sprintf("key-%04d", i)))
		if err != nil || !ok || string(got.Value) != fmt.Sprintf("value-payload-%04d", i) {
			t.Fatalf("Get(%d) ok=%v got=%q err=%v", i, ok, got.Value, err)
		}
	}
	if _, ok, err := tbl.Get([]byte("missing-key")); err != nil || ok {
		t.Fatalf("expected miss, got ok=%v err=%v", ok, err)
	}
	_ = tbl.Close()

	// Corrupt a byte inside the first data block -> Read MUST return ErrCorruptSSTable.
	data, _ := os.ReadFile(path)
	data[20] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	tbl2, err := Open(path, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl2.Close()
	if _, _, err := tbl2.Get([]byte("key-0000")); !errors.Is(err, record.ErrCorruptSSTable) {
		t.Fatalf("expected ErrCorruptSSTable, got %v", err)
	}
}
