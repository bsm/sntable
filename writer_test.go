package sntable_test

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/bsm/sntable"
)

func TestWriter(t *testing.T) {
	testdata := []byte("testdata")

	t.Run("write empty", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := sntable.NewWriter(buf, nil)
		ok(t, w.Close())
		equal(t, buf.Len(), 16)
	})

	t.Run("prevent out-of-order appends", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := sntable.NewWriter(buf, nil)
		defer func() { _ = w.Close() }()

		ok(t, w.Append(20, testdata))
		errMsg(t, w.Append(19, testdata), `sntable: attempted an out-of-order append, 19 must be > 20`)
		ok(t, w.Append(22, testdata))
		errMsg(t, w.Append(20, testdata), `sntable: attempted an out-of-order append, 20 must be > 22`)
		ok(t, w.Append(23, testdata))
		errMsg(t, w.Append(23, testdata), `sntable: attempted an out-of-order append, 23 must be > 23`)
		ok(t, w.Append(24, testdata))
	})

	t.Run("write (non-compressable)", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := sntable.NewWriter(buf, nil)

		rnd := rand.New(rand.NewSource(1))
		val := make([]byte, 128)
		for key := uint64(0); key < 100000; key += 2 {
			_, err := rnd.Read(val)
			ok(t, err)
			ok(t, w.Append(key, val))
		}
		ok(t, w.Close())
		approx(t, buf.Len(), 6575289, 1024)
		equal(t, buf.String()[buf.Len()-8:], "\x47\x27\x86\xBE\x1F\x7a\x65\xDB")
	})

	t.Run("write (well-compressable)", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := sntable.NewWriter(buf, nil)

		val := bytes.Repeat(testdata, 16)
		for key := uint64(0); key < 100000; key += 2 {
			ok(t, w.Append(key, val))
		}
		ok(t, w.Close())
		approx(t, buf.Len(), 382311, 1024)
		equal(t, buf.String()[buf.Len()-8:], "\x47\x27\x86\xBE\x1F\x7a\x65\xDB")
	})

	t.Run("round-trip with zstd", func(t *testing.T) {
		buf := new(bytes.Buffer)
		w := sntable.NewWriter(buf, &sntable.WriterOptions{Compression: sntable.ZstdCompression})

		val := bytes.Repeat(testdata, 16)
		for key := uint64(0); key < 10000; key += 2 {
			ok(t, w.Append(key, val))
		}
		ok(t, w.Close())

		r, err := sntable.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
		ok(t, err)
		got, err := r.Get(4242)
		ok(t, err)
		equal(t, string(got), string(val))
	})
}
