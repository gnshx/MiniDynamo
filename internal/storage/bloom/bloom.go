package bloom

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

var ErrCorruptFilter = errors.New("corrupt bloom filter")

// Filter is a probabilistic set membership structure using double hashing.
type Filter struct {
	k    uint32
	bits []byte
	m    uint64
}

// OptimalParams computes bit count m and hash count k for n expected keys at FPR p:
//
//	m = -n * ln(p) / (ln 2)^2
//	k = (m / n) * ln 2
func OptimalParams(expectedKeys int, fpr float64) (m uint64, k uint32) {
	if expectedKeys < 1 {
		expectedKeys = 1
	}
	if fpr <= 0 || fpr >= 1 {
		fpr = 0.01
	}
	ln2 := math.Ln2
	mf := -float64(expectedKeys) * math.Log(fpr) / (ln2 * ln2)
	m = uint64(math.Ceil(mf))
	if m < 64 {
		m = 64
	}
	// Round up to byte boundary for clean serialization.
	m = ((m + 7) / 8) * 8
	kf := (float64(m) / float64(expectedKeys)) * ln2
	k = uint32(math.Round(kf))
	if k < 1 {
		k = 1
	}
	if k > 16 {
		k = 16
	}
	return m, k
}

// New allocates a Bloom filter sized for expectedKeys and target false-positive rate fpr.
func New(expectedKeys int, fpr float64) *Filter {
	m, k := OptimalParams(expectedKeys, fpr)
	return &Filter{
		k:    k,
		bits: make([]byte, m/8),
		m:    m,
	}
}

func hashes(key []byte) (uint64, uint64) {
	h1 := fnv.New64a()
	_, _ = h1.Write(key)
	a := h1.Sum64()

	// Independent second hash via salted FNV-1a + bit mixing.
	h2 := fnv.New64a()
	_, _ = h2.Write([]byte{0x9e, 0x37, 0x79, 0xb9, 0x7f, 0x4a, 0x7c, 0x15})
	_, _ = h2.Write(key)
	b := h2.Sum64()
	b = (b>>17 | b<<47) ^ 0x517cc1b727220a95
	if b == 0 {
		b = 0x27d4eb2f165667c5
	}
	return a, b
}

// Add inserts key into the filter.
func (f *Filter) Add(key []byte) {
	h1, h2 := hashes(key)
	for i := uint32(0); i < f.k; i++ {
		idx := (h1 + uint64(i)*h2) % f.m
		f.bits[idx/8] |= 1 << (idx % 8)
	}
}

// MayContain returns false only if key is definitely absent.
func (f *Filter) MayContain(key []byte) bool {
	if f == nil || f.m == 0 || len(f.bits) == 0 {
		return true
	}
	h1, h2 := hashes(key)
	for i := uint32(0); i < f.k; i++ {
		idx := (h1 + uint64(i)*h2) % f.m
		if (f.bits[idx/8] & (1 << (idx % 8))) == 0 {
			return false
		}
	}
	return true
}

// HashCount returns k.
func (f *Filter) HashCount() uint32 { return f.k }

// BitCount returns m.
func (f *Filter) BitCount() uint64 { return f.m }

// Marshal encodes [k:4][bitset_len:4][bitset_bytes].
func (f *Filter) Marshal() []byte {
	out := make([]byte, 8+len(f.bits))
	binary.LittleEndian.PutUint32(out[0:4], f.k)
	binary.LittleEndian.PutUint32(out[4:8], uint32(len(f.bits)))
	copy(out[8:], f.bits)
	return out
}

// Unmarshal decodes a serialized Bloom filter.
func Unmarshal(data []byte) (*Filter, error) {
	if len(data) < 8 {
		return nil, ErrCorruptFilter
	}
	k := binary.LittleEndian.Uint32(data[0:4])
	n := binary.LittleEndian.Uint32(data[4:8])
	if k == 0 || k > 32 || n == 0 || len(data) != 8+int(n) {
		return nil, ErrCorruptFilter
	}
	bits := make([]byte, n)
	copy(bits, data[8:])
	return &Filter{k: k, bits: bits, m: uint64(n) * 8}, nil
}
