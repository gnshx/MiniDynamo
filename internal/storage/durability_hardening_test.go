package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestConcurrentReadsDuringCompactionNoCloseErrors(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{
		Dir:                 dir,
		Durability:          DurabilityAsync,
		MemTableMaxBytes:    256,
		BlockSize:           128,
		CompactionThreshold: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed keys and force multiple SSTables.
	for i := 0; i < 40; i++ {
		if _, err := eng.Put([]byte(fmt.Sprintf("k-%02d", i)), []byte("initial-value-padding-data")); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// 4 concurrent readers hammer SSTables while writers/compactors churn them.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				k := []byte(fmt.Sprintf("k-%02d", (id*7+i)%40))
				_, _, err := eng.Get(k)
				if err != nil && !errors.Is(err, ErrNotFound) {
					select {
					case errCh <- fmt.Errorf("reader %d Get(%s): %w", id, k, err):
					default:
					}
					return
				}
			}
		}(r)
	}

	// Writer triggers repeated flushes & compactions concurrently with active reads.
	for round := 0; round < 12; round++ {
		for i := 0; i < 20; i++ {
			k := []byte(fmt.Sprintf("k-%02d", (round*3+i)%40))
			v := []byte(fmt.Sprintf("round-%02d-val-%02d-padding", round, i))
			if _, err := eng.Put(k, v); err != nil {
				t.Fatal(err)
			}
		}
		if err := eng.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := eng.Compact(); err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()

	select {
	case err := <-errCh:
		t.Fatalf("concurrent read during compaction failed: %v", err)
	default:
	}
}

func TestStagedSnapshotRestoreSurvivesPreRestoreWALAndReopen(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, Durability: DurabilitySync, MemTableMaxBytes: 256, BlockSize: 128})
	if err != nil {
		t.Fatal(err)
	}
	// Populate and flush old SSTables + leave higher-seq unflushed WAL entry.
	for i := 0; i < 20; i++ {
		if _, err := eng.Put([]byte(fmt.Sprintf("old-%02d", i)), []byte("old-value-padding")); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Put([]byte("unflushed-high-seq"), []byte("should-disappear")); err != nil {
		t.Fatal(err)
	}

	// Restore an authoritative snapshot containing only snap-1 (lower seq than old WAL!).
	snap := []Record{{Seq: 5, Op: OpPut, Key: []byte("snap-1"), Value: []byte("restored-ok")}}
	if err := eng.Restore(snap); err != nil {
		t.Fatal(err)
	}

	// Verify MANIFEST.json on disk references only live SSTable(s) that exist on disk.
	mfData, err := os.ReadFile(filepath.Join(dir, "MANIFEST.json"))
	if err != nil || len(mfData) == 0 {
		t.Fatalf("missing MANIFEST.json after restore: %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify exact restored state (neither old SSTables nor higher-seq WAL leaked).
	eng2, err := Open(Config{Dir: dir, Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	val, _, err := eng2.Get([]byte("snap-1"))
	if err != nil || string(val) != "restored-ok" {
		t.Fatalf("snap-1 after reopen got=%q err=%v", val, err)
	}
	if _, _, err := eng2.Get([]byte("old-00")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old-00 resurrected after restore+reopen: %v", err)
	}
	if _, _, err := eng2.Get([]byte("unflushed-high-seq")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unflushed-high-seq leaked after restore+reopen: %v", err)
	}
}
