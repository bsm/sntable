package sntable

import (
	"bytes"
	"testing"
)

func TestBloomFilter_roundtrip(t *testing.T) {
	f := newBloomFilter(1000, 10)
	for i := range uint64(1000) {
		f.add(i * 7)
	}
	for i := range uint64(1000) {
		if !f.has(i * 7) {
			t.Fatalf("false negative for %d", i*7)
		}
	}

	// false-positive rate should be in the right ballpark for 10 bits/key
	var fp int
	for i := range uint64(100_000) {
		key := i*7 + 3 // never a multiple of 7
		if f.has(key) {
			fp++
		}
	}
	if rate := float64(fp) / 100_000; rate > 0.03 {
		t.Fatalf("false-positive rate too high: %.4f", rate)
	}
}

func TestBloomFilter_serialisation(t *testing.T) {
	f := newBloomFilter(500, 12)
	for i := range uint64(500) {
		f.add(i)
	}

	var buf bytes.Buffer
	if _, err := f.writeTo(&buf); err != nil {
		t.Fatal(err)
	}

	got, err := readBloomFilter(bytes.NewReader(buf.Bytes()), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got.k != f.k || got.nbits != f.nbits {
		t.Fatalf("header mismatch: k=%d nbits=%d, want k=%d nbits=%d", got.k, got.nbits, f.k, f.nbits)
	}
	for i := range uint64(500) {
		if !got.has(i) {
			t.Fatalf("false negative after reload for %d", i)
		}
	}
}
