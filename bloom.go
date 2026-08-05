package sntable

import (
	"encoding/binary"
	"io"
	"math"
)

// bloomFilter is a classic bloom filter over uint64 keys. sntable keys are
// already integers, so there is no variable-length key to hash first - a fast
// integer bit-mix is enough to spread the bits.
//
// The filter is stored in the table file and loaded fully into memory when the
// reader opens. Its whole purpose is to answer "definitely absent" without
// touching the data blocks: on the miss-heavy lookup patterns this library is
// built for, most Get calls never read a block at all.
type bloomFilter struct {
	bits  []uint64
	k     int    // number of hash probes
	nbits uint64 // len(bits)*64, cached
}

// newBloomFilter sizes a filter for an expected number of keys at the given
// bits-per-key. 10 bits/key gives a ~1% false-positive rate. The estimate only
// affects accuracy: too low degrades the false-positive rate but never breaks
// correctness (a bloom filter has no false negatives).
func newBloomFilter(expectedKeys, bitsPerKey int) *bloomFilter {
	if expectedKeys < 1 {
		expectedKeys = 1
	}
	if bitsPerKey < 1 {
		bitsPerKey = 10
	}

	nwords := max((uint64(expectedKeys)*uint64(bitsPerKey)+63)/64, 1)

	k := int(float64(bitsPerKey)*math.Ln2 + 0.5)
	if k < 1 {
		k = 1
	} else if k > 30 {
		k = 30
	}

	return &bloomFilter{bits: make([]uint64, nwords), k: k, nbits: nwords * 64}
}

// bloomMix is splitmix64: a fast, well-spread integer hash. Keys that are
// already hashes still benefit, since low bits of a caller's hash may be weak.
func bloomMix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// probe positions use double hashing: pos_i = h1 + i*h2. Both derive from one
// mix, so add() and has() must compute them identically.
func (f *bloomFilter) hashes(key uint64) (h1, h2 uint64) {
	h1 = bloomMix(key)
	h2 = bloomMix(key+0x9e3779b97f4a7c15) | 1 // odd, so it strides all words
	return
}

func (f *bloomFilter) add(key uint64) {
	h1, h2 := f.hashes(key)
	for i := 0; i < f.k; i++ {
		p := (h1 + uint64(i)*h2) % f.nbits
		f.bits[p>>6] |= 1 << (p & 63)
	}
}

func (f *bloomFilter) has(key uint64) bool {
	h1, h2 := f.hashes(key)
	for i := 0; i < f.k; i++ {
		p := (h1 + uint64(i)*h2) % f.nbits
		if f.bits[p>>6]&(1<<(p&63)) == 0 {
			return false
		}
	}
	return true
}

// on-disk layout: [k uint32][nwords uint64][words... uint64 LE].
const bloomHeaderLen = 12

func (f *bloomFilter) writeTo(w io.Writer) (int, error) {
	hdr := make([]byte, bloomHeaderLen)
	binary.LittleEndian.PutUint32(hdr[0:], uint32(f.k))
	binary.LittleEndian.PutUint64(hdr[4:], uint64(len(f.bits)))

	body := make([]byte, 8*len(f.bits))
	for i, word := range f.bits {
		binary.LittleEndian.PutUint64(body[i*8:], word)
	}

	n1, err := w.Write(hdr)
	if err != nil {
		return n1, err
	}
	n2, err := w.Write(body)
	return n1 + n2, err
}

func readBloomFilter(r io.ReaderAt, off int64) (*bloomFilter, error) {
	hdr := make([]byte, bloomHeaderLen)
	if _, err := r.ReadAt(hdr, off); err != nil {
		return nil, err
	}
	k := int(binary.LittleEndian.Uint32(hdr[0:]))
	nwords := binary.LittleEndian.Uint64(hdr[4:])

	body := make([]byte, 8*nwords)
	if _, err := r.ReadAt(body, off+bloomHeaderLen); err != nil {
		return nil, err
	}
	bits := make([]uint64, nwords)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(body[i*8:])
	}
	return &bloomFilter{bits: bits, k: k, nbits: nwords * 64}, nil
}
