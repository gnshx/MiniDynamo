package bloom

import (
	"fmt"
	"testing"
)

func TestOptimalParamsAndFalsePositiveRate(t *testing.T) {
	// Spec example: n=100,000, p=0.01 -> ~117 KiB, k=7.
	m, k := OptimalParams(100000, 0.01)
	if k != 7 {
		t.Fatalf("expected k=7, got %d", k)
	}
	kib := float64(m) / 8.0 / 1024.0
	if kib < 115.0 || kib > 120.0 {
		t.Fatalf("expected ~117 KiB, got %.2f KiB", kib)
	}

	const n = 10000
	f := New(n, 0.01)
	for i := 0; i < n; i++ {
		f.Add([]byte(fmt.Sprintf("present-%d", i)))
	}
	// Zero false negatives.
	for i := 0; i < n; i++ {
		if !f.MayContain([]byte(fmt.Sprintf("present-%d", i))) {
			t.Fatalf("false negative for key %d", i)
		}
	}
	// Measure empirical FPR on disjoint keys.
	fp := 0
	const trials = 10000
	for i := 0; i < trials; i++ {
		if f.MayContain([]byte(fmt.Sprintf("absent-%d", i))) {
			fp++
		}
	}
	rate := float64(fp) / trials
	if rate > 0.025 {
		t.Fatalf("empirical FPR %.4f exceeds tolerance (target 0.01)", rate)
	}

	// Marshal/Unmarshal round-trip.
	f2, err := Unmarshal(f.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	if !f2.MayContain([]byte("present-42")) {
		t.Fatal("unmarshaled filter lost key")
	}
}
