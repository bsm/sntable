package sntable_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/bsm/sntable"
)

// seedReader(100) produces 100 keys across 4 blocks:
//
//	B0:   0..120
//	B1: 124..244
//	B2: 248..368
//	B3: 372..396
func mustSeedReader(t *testing.T, sz int) *sntable.Reader {
	t.Helper()
	r, err := seedReader(sz)
	ok(t, err)
	return r
}

func TestReader(t *testing.T) {
	t.Run("init", func(t *testing.T) {
		subject := mustSeedReader(t, 100)
		equal(t, subject.NumBlocks(), 4)

		tr10k := mustSeedReader(t, 10000)
		equal(t, tr10k.NumBlocks(), 323)
	})

	t.Run("Get/Append", func(t *testing.T) {
		subject := mustSeedReader(t, 100)
		for i := uint64(0); i <= 396; i += 4 {
			val, err := subject.Get(i)
			ok(t, err)
			hasSuffix(t, val, fmt.Sprintf("%04d", i), fmt.Sprintf("for %d", i))
		}

		_, err := subject.Get(1)
		errIs(t, err, sntable.ErrNotFound)
		_, err = subject.Get(395)
		errIs(t, err, sntable.ErrNotFound)
		_, err = subject.Get(400)
		errIs(t, err, sntable.ErrNotFound)
	})

	t.Run("retrieve blocks", func(t *testing.T) {
		subject := mustSeedReader(t, 100)

		b0, err := subject.GetBlock(0)
		ok(t, err)
		equal(t, b0.Pos(), 0)

		b1, err := subject.GetBlock(1)
		ok(t, err)
		equal(t, b1.Pos(), 1)

		b0, err = subject.GetBlock(-1)
		ok(t, err)
		equal(t, b0.Pos(), 0)
	})

	t.Run("seek blocks", func(t *testing.T) {
		subject := mustSeedReader(t, 100)
		for _, tc := range []struct{ key, pos int }{
			{50, 0}, {120, 0}, {121, 1}, {360, 2},
			{370, 3}, {396, 3}, {397, 4}, {1000, 4},
		} {
			b, err := subject.SeekBlock(uint64(tc.key))
			ok(t, err)
			hasPos(t, b, tc.pos, fmt.Sprintf("key %d", tc.key))
		}
	})

	// B1 (124..244) is split into 2 sections:
	//	S0: 124..184
	//	S1: 188..244
	t.Run("BlockReader", func(t *testing.T) {
		t.Run("pos", func(t *testing.T) {
			block, err := mustSeedReader(t, 100).GetBlock(1)
			ok(t, err)
			equal(t, block.Pos(), 1)
		})

		t.Run("sections", func(t *testing.T) {
			block, err := mustSeedReader(t, 100).GetBlock(1)
			ok(t, err)
			equal(t, block.NumSections(), 2)
			equal(t, block.GetSection(0).Pos(), 0)
			equal(t, block.GetSection(1).Pos(), 1)
			equal(t, block.GetSection(2).Pos(), 2)
			equal(t, block.GetSection(3).Pos(), 2)
			equal(t, block.GetSection(-1).Pos(), 0)
		})

		t.Run("seek sections", func(t *testing.T) {
			block, err := mustSeedReader(t, 100).GetBlock(1)
			ok(t, err)
			for _, tc := range []struct{ key, pos int }{
				{0, 0}, {120, 0}, {184, 0}, {187, 0},
				{188, 1}, {244, 1}, {245, 2},
			} {
				equal(t, block.SeekSection(uint64(tc.key)).Pos(), tc.pos, fmt.Sprintf("key %d", tc.key))
			}
		})
	})

	// S1: 188..244
	t.Run("SectionReader", func(t *testing.T) {
		getSection := func(t *testing.T) *sntable.SectionReader {
			t.Helper()
			block, err := mustSeedReader(t, 100).GetBlock(1)
			ok(t, err)
			return block.GetSection(1)
		}

		t.Run("pos", func(t *testing.T) {
			equal(t, getSection(t).Pos(), 1)
		})

		t.Run("seek", func(t *testing.T) {
			section := getSection(t)
			isTrue(t, section.Seek(200))
			isTrue(t, section.Next())
			equal(t, section.Key(), uint64(200))

			isTrue(t, section.Seek(229))
			isTrue(t, section.Next())
			equal(t, section.Key(), uint64(232))
		})

		t.Run("iterate", func(t *testing.T) {
			section := getSection(t)

			isTrue(t, section.More())
			isTrue(t, section.Next())
			equal(t, section.Key(), uint64(188))
			hasSuffix(t, section.Value(), "0188")

			isTrue(t, section.More())
			isTrue(t, section.Next())
			equal(t, section.Key(), uint64(192))
			hasSuffix(t, section.Value(), "0192")

			for range 12 {
				isTrue(t, section.More())
				isTrue(t, section.Next())
			}
			equal(t, section.Key(), uint64(240))
			hasSuffix(t, section.Value(), "0240")

			isTrue(t, section.More())
			isTrue(t, section.Next())
			equal(t, section.Key(), uint64(244))
			hasSuffix(t, section.Value(), "0244")

			isFalse(t, section.More())
			isFalse(t, section.Next())
		})
	})

	t.Run("Iterator", func(t *testing.T) {
		t.Run("iterate from beginning", func(t *testing.T) {
			iter, err := mustSeedReader(t, 100).Seek(0)
			ok(t, err)
			defer iter.Release()

			isTrue(t, iter.More())
			isTrue(t, iter.Next())
			equal(t, iter.Key(), uint64(0))
			hasSuffix(t, iter.Value(), "0000")

			isTrue(t, iter.More())
			isTrue(t, iter.Next())
			equal(t, iter.Key(), uint64(4))
			hasSuffix(t, iter.Value(), "0004")

			for range 97 {
				isTrue(t, iter.More())
				isTrue(t, iter.Next())
			}

			isTrue(t, iter.More())
			isTrue(t, iter.Next())
			equal(t, iter.Key(), uint64(396))
			hasSuffix(t, iter.Value(), "0396")

			isFalse(t, iter.More())
			isFalse(t, iter.Next())
			ok(t, iter.Err())
		})

		t.Run("iterate from middle", func(t *testing.T) {
			iter, err := mustSeedReader(t, 100).Seek(200)
			ok(t, err)
			defer iter.Release()

			isTrue(t, iter.Next())
			equal(t, iter.Key(), uint64(200))
		})

		t.Run("iterate from last entry", func(t *testing.T) {
			iter, err := mustSeedReader(t, 100).Seek(396)
			ok(t, err)
			defer iter.Release()

			isTrue(t, iter.More())
			isTrue(t, iter.Next())
			equal(t, iter.Key(), uint64(396))
			hasSuffix(t, iter.Value(), "0396")

			isFalse(t, iter.More())
			isFalse(t, iter.Next())
			ok(t, iter.Err())
		})

		t.Run("not iterate when past the end", func(t *testing.T) {
			iter, err := mustSeedReader(t, 100).Seek(1000)
			ok(t, err)
			defer iter.Release()

			isFalse(t, iter.More())
			isFalse(t, iter.Next())
			ok(t, iter.Err())
		})
	})
}

// buildBloomTable writes n keys (0,2,4,...) with the given options and returns
// a reader.
func buildBloomTable(t *testing.T, n int, o *sntable.WriterOptions) *sntable.Reader {
	t.Helper()

	var buf bytes.Buffer
	w := sntable.NewWriter(&buf, o)
	for i := range n {
		key := uint64(i * 2) // only even keys are present
		if err := w.Append(key, []byte{byte(i), byte(i >> 8)}); err != nil {
			t.Fatal(err)
		}
	}
	ok(t, w.Close())

	r, err := sntable.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	ok(t, err)
	return r
}

func TestReader_withBloom(t *testing.T) {
	const n = 5000
	opts := &sntable.WriterOptions{
		Compression:       sntable.NoCompression,
		BloomBitsPerKey:   10,
		BloomExpectedKeys: n,
	}
	r := buildBloomTable(t, n, opts)

	// every present (even) key resolves
	for i := range n {
		val, err := r.Get(uint64(i * 2))
		ok(t, err)
		equal(t, val[0], byte(i))
	}

	// odd keys are absent
	for i := range n {
		_, err := r.Get(uint64(i*2 + 1))
		errIs(t, err, sntable.ErrNotFound)
	}

	// a key past the end is absent
	_, err := r.Get(uint64(n * 4))
	errIs(t, err, sntable.ErrNotFound)
}

// TestReader_bloomMatchesNoBloom asserts the filter changes performance, not
// results: the same query set gives identical answers with and without it.
func TestReader_bloomMatchesNoBloom(t *testing.T) {
	const n = 2000
	plain := buildBloomTable(t, n, &sntable.WriterOptions{Compression: sntable.NoCompression})
	withBloom := buildBloomTable(t, n, &sntable.WriterOptions{
		Compression:       sntable.NoCompression,
		BloomBitsPerKey:   10,
		BloomExpectedKeys: n,
	})

	for key := range uint64(n*2 + 50) {
		vp, ep := plain.Get(key)
		vb, eb := withBloom.Get(key)
		if (ep == nil) != (eb == nil) || !bytes.Equal(vp, vb) {
			t.Fatalf("mismatch at key %d: plain=(%v,%v) bloom=(%v,%v)", key, vp, ep, vb, eb)
		}
	}
}
