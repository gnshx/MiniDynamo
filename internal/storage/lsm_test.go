package storage

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestLSMFlushCompactionDeleteAndRecovery(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{
		Dir:                 dir,
		Durability:          DurabilitySync,
		MemTableMaxBytes:    512,
		BlockSize:           256,
		CompactionThreshold: 3,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write enough data to trigger multiple flushes and compactions.
	for i := 0; i < 60; i++ {
		if _, err := eng.Put([]byte(fmt.Sprintf("k-%03d", i)), []byte(fmt.Sprintf("initial-value-%03d-padding", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	// Delete even keys and compact again -> deleted keys MUST never resurrect.
	for i := 0; i < 60; i += 2 {
		if _, err := eng.Delete([]byte(fmt.Sprintf("k-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := eng.Compact(); err != nil {
		t.Fatal(err)
	}
	st := eng.Stats()
	if st.FlushCount == 0 || st.CompactionCount == 0 {
		t.Fatalf("expected flushes and compactions, got %+v", st)
	}

	// Leave an unreferenced orphan SSTable and .tmp file to verify recovery cleanup.
	_ = os.WriteFile(filepath.Join(dir, "999999.sst"), []byte("garbage"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "MANIFEST.json.tmp"), []byte("partial"), 0o644)
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	eng2, err := Open(Config{Dir: dir, Durability: DurabilitySync, MemTableMaxBytes: 512, BlockSize: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	for i := 0; i < 60; i++ {
		k := []byte(fmt.Sprintf("k-%03d", i))
		val, _, err := eng2.Get(k)
		if i%2 == 0 {
			if !errors.Is(err, ErrNotFound) {
				t.Fatalf("deleted key %s resurrected after compaction+reopen: val=%q err=%v", k, val, err)
			}
		} else {
			want := fmt.Sprintf("initial-value-%03d-padding", i)
			if err != nil || string(val) != want {
				t.Fatalf("key %s got=%q err=%v want=%q", k, val, err, want)
			}
		}
	}

	// Randomized check with frequent flushes & compactions against reference map.
	rng := rand.New(rand.NewSource(99))
	ref := make(map[string]string)
	for i := 1; i < 60; i += 2 {
		ref[fmt.Sprintf("k-%03d", i)] = fmt.Sprintf("initial-value-%03d-padding", i)
	}
	for step := 0; step < 300; step++ {
		k := fmt.Sprintf("k-%03d", rng.Intn(60))
		switch rng.Intn(4) {
		case 0:
			v := fmt.Sprintf("v-%d-data-padding", rng.Intn(9999))
			if _, err := eng2.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			ref[k] = v
		case 1:
			if _, err := eng2.Delete([]byte(k)); err != nil {
				t.Fatal(err)
			}
			delete(ref, k)
		case 2:
			got, _, err := eng2.Get([]byte(k))
			want, ok := ref[k]
			if ok && (err != nil || string(got) != want) {
				t.Fatalf("step %d Get(%s)=%q err=%v want=%q", step, k, got, err, want)
			}
			if !ok && !errors.Is(err, ErrNotFound) {
				t.Fatalf("step %d Get(%s) expected ErrNotFound got %q err=%v", step, k, got, err)
			}
		case 3:
			if step%50 == 0 {
				if err := eng2.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}
