package storage

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestEnginePutGetDeleteAndRecover(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	seq1, err := eng.Put([]byte("user-101"), []byte("Ganesh"))
	if err != nil || seq1 != 1 {
		t.Fatalf("Put seq=%d err=%v", seq1, err)
	}
	if _, err := eng.Put([]byte("temp"), []byte("gone")); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Delete([]byte("temp")); err != nil {
		t.Fatal(err)
	}
	val, seq, err := eng.Get([]byte("user-101"))
	if err != nil || string(val) != "Ganesh" || seq != 1 {
		t.Fatalf("Get val=%q seq=%d err=%v", val, seq, err)
	}
	// Mutating caller's returned slice must not corrupt engine state.
	val[0] = 'X'
	val2, _, _ := eng.Get([]byte("user-101"))
	if string(val2) != "Ganesh" {
		t.Fatalf("engine state mutated by caller: %q", val2)
	}
	if _, _, err := eng.Get([]byte("temp")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted key, got %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify durable crash recovery.
	eng2, err := Open(Config{Dir: dir, Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()
	got, _, err := eng2.Get([]byte("user-101"))
	if err != nil || string(got) != "Ganesh" {
		t.Fatalf("after reopen got=%q err=%v", got, err)
	}
	if _, _, err := eng2.Get([]byte("temp")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted key resurrected after reopen: %v", err)
	}
	// Sequence number continues monotonically after recovery.
	seq4, err := eng2.Put([]byte("k4"), []byte("v4"))
	if err != nil || seq4 != 4 {
		t.Fatalf("expected seq=4 after reopen, got %d err=%v", seq4, err)
	}
}

func TestEngineRefusesCorruptWALAndPropagatesWriteFailure(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	// Force underlying WAL failure by closing the WAL handle directly while engine stays open.
	if err := eng.walFile.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Put([]byte("k2"), []byte("should-fail")); err == nil {
		t.Fatal("expected write error when WAL is closed")
	}
	if _, _, err := eng.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed WAL write must NOT enter MemTable, got err=%v", err)
	}
	_ = eng.Close()

	// Corrupt a byte in wal.log -> Open MUST fail with ErrCorruptWAL.
	walPath := filepath.Join(dir, "wal.log")
	data, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0x01
	if err := os.WriteFile(walPath, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{Dir: dir, Durability: DurabilitySync}); !errors.Is(err, ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL, got %v", err)
	}
}

func TestEngineConcurrentAccess(t *testing.T) {
	dir := t.TempDir()
	eng, err := Open(Config{Dir: dir, Durability: DurabilityAsync})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				k := []byte(fmt.Sprintf("k-%d-%d", id, i%10))
				v := []byte(fmt.Sprintf("v-%d-%d", id, i))
				if _, err := eng.Put(k, v); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if i%3 == 0 {
					_, _, _ = eng.Get(k)
				}
				if i%7 == 0 {
					if _, err := eng.Delete(k); err != nil {
						t.Errorf("Delete: %v", err)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestEngineRandomizedStateModel(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(42))
	ref := make(map[string]string)

	eng, err := Open(Config{Dir: dir, Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}

	keys := make([]string, 50)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%03d", i)
	}

	for step := 0; step < 500; step++ {
		k := keys[rng.Intn(len(keys))]
		switch rng.Intn(5) {
		case 0, 1:
			v := fmt.Sprintf("val-%d", rng.Intn(100000))
			if _, err := eng.Put([]byte(k), []byte(v)); err != nil {
				t.Fatalf("step %d Put: %v", step, err)
			}
			ref[k] = v
		case 2:
			if _, err := eng.Delete([]byte(k)); err != nil {
				t.Fatalf("step %d Delete: %v", step, err)
			}
			delete(ref, k)
		case 3:
			got, _, err := eng.Get([]byte(k))
			want, exists := ref[k]
			if exists {
				if err != nil || string(got) != want {
					t.Fatalf("step %d Get(%s) got=%q err=%v want=%q", step, k, got, err, want)
				}
			} else if !errors.Is(err, ErrNotFound) {
				t.Fatalf("step %d Get(%s) expected ErrNotFound, got %q err=%v", step, k, got, err)
			}
		case 4:
			if step > 0 && step%100 == 0 {
				if err := eng.Close(); err != nil {
					t.Fatal(err)
				}
				eng, err = Open(Config{Dir: dir, Durability: DurabilitySync})
				if err != nil {
					t.Fatalf("step %d Reopen: %v", step, err)
				}
			}
		}
	}
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	// Final full verification after reopen.
	eng, err = Open(Config{Dir: dir, Durability: DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	for _, k := range keys {
		got, _, err := eng.Get([]byte(k))
		want, exists := ref[k]
		if exists {
			if err != nil || string(got) != want {
				t.Fatalf("final Get(%s) got=%q err=%v want=%q", k, got, err, want)
			}
		} else if !errors.Is(err, ErrNotFound) {
			t.Fatalf("final Get(%s) expected ErrNotFound, got %q err=%v", k, got, err)
		}
	}
}
