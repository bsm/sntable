package sntable

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/klauspost/compress/snappy"
)

// WriterOptions define writer specific options.
type WriterOptions struct {
	// BlockSize is the minimum uncompressed size in bytes of each table block.
	// Default: 4KiB.
	BlockSize int

	// BlockRestartInterval is the number of keys between restart points
	// for delta encoding of keys.
	//
	// Default: 16.
	BlockRestartInterval int

	// The compression codec to use.
	// Default: SnappyCompression.
	Compression Compression

	// BloomBitsPerKey enables an in-file bloom filter with this many bits per
	// key. 10 gives a ~1% false-positive rate. Zero (the default) disables the
	// filter and keeps the file format identical to older versions.
	//
	// A filter lets the reader answer "definitely absent" without reading a
	// data block, which is a large win when most lookups miss.
	BloomBitsPerKey int

	// BloomExpectedKeys sizes the bloom filter up front so the writer never has
	// to buffer keys. It is required when BloomBitsPerKey > 0. A rough estimate
	// is fine: too low only raises the false-positive rate, it never causes a
	// false negative.
	BloomExpectedKeys int
}

func (o *WriterOptions) norm() *WriterOptions {
	var oo WriterOptions
	if o != nil {
		oo = *o
	}

	if oo.BlockSize < 1 {
		oo.BlockSize = 1 << 12
	}
	if oo.BlockRestartInterval < 1 {
		oo.BlockRestartInterval = 16
	}
	if !oo.Compression.isValid() {
		oo.Compression = SnappyCompression
	}

	return &oo
}

// Writer instances can write a table.
type Writer struct {
	w io.Writer
	o *WriterOptions

	block blockInfo // the current block info
	blen  int       // the number of entries in the current block
	soffs []int     // section offsets in the current block

	buf []byte // plain buffer
	cmp []byte // compression buffer
	tmp []byte // scratch buffer

	index []blockInfo
	bloom *bloomFilter // nil unless enabled via options
}

// NewWriter wraps a writer and returns a Writer.
func NewWriter(w io.Writer, o *WriterOptions) *Writer {
	oo := o.norm()

	var bloom *bloomFilter
	if oo.BloomBitsPerKey > 0 {
		bloom = newBloomFilter(oo.BloomExpectedKeys, oo.BloomBitsPerKey)
	}

	return &Writer{
		w:     w,
		o:     oo,
		tmp:   make([]byte, 2*binary.MaxVarintLen64),
		bloom: bloom,
	}
}

// Append appends a cell to the store.
func (w *Writer) Append(key uint64, value []byte) error {
	if w.tmp == nil {
		return errClosed
	}

	if key <= w.block.MaxKey && (w.blen != 0 || len(w.index) != 0) {
		return fmt.Errorf("sntable: attempted an out-of-order append, %v must be > %v", key, w.block.MaxKey)
	}

	if len(w.buf) != 0 && len(w.buf)+len(value)+2*binary.MaxVarintLen64 > w.o.BlockSize {
		if err := w.flush(); err != nil {
			return err
		}
	}

	if w.bloom != nil {
		w.bloom.add(key)
	}

	skey := key
	if w.blen%w.o.BlockRestartInterval == 0 { // new section?
		w.soffs = append(w.soffs, len(w.buf))
	} else {
		skey -= w.block.MaxKey // apply delta-encoding
	}

	n := binary.PutUvarint(w.tmp[0:], uint64(skey))
	n += binary.PutUvarint(w.tmp[n:], uint64(len(value)))
	w.buf = append(w.buf, w.tmp[:n]...)
	w.buf = append(w.buf, value...)

	w.blen++
	w.block.MaxKey = key

	return nil
}

// Close closes the writer
func (w *Writer) Close() error {
	if w.tmp == nil {
		return errClosed
	}
	if err := w.flush(); err != nil {
		return err
	}

	// The bloom section sits between the data blocks and the index, so its
	// start doubles as the exclusive upper bound of the last data block.
	var bloomOffset int64
	if w.bloom != nil {
		bloomOffset = w.block.Offset
		n, err := w.bloom.writeTo(w.w)
		if err != nil {
			return err
		}
		// writeTo goes straight to the underlying writer, so account for the
		// bytes it wrote to keep block.Offset (our running file position) exact.
		w.block.Offset += int64(n)
	}

	indexOffset := w.block.Offset
	if err := w.writeIndex(); err != nil {
		return err
	}

	if err := w.writeFooter(indexOffset, bloomOffset); err != nil {
		return err
	}
	w.tmp = nil
	return nil
}

func (w *Writer) writeIndex() error {
	var prev blockInfo

	for i, ent := range w.index {
		key := ent.MaxKey
		off := ent.Offset
		if i != 0 { // delta-encode
			key -= prev.MaxKey
			off -= prev.Offset
		}
		prev = ent

		n := binary.PutUvarint(w.tmp[0:], uint64(key))
		n += binary.PutUvarint(w.tmp[n:], uint64(off))

		if err := w.writeRaw(w.tmp[:n]); err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) writeFooter(indexOffset, bloomOffset int64) error {
	binary.LittleEndian.PutUint64(w.tmp[0:], uint64(indexOffset))

	// No filter: keep the 16-byte v1 footer so the file stays byte-identical
	// to older writers and older readers can still open it.
	if w.bloom == nil {
		if err := w.writeRaw(w.tmp[:8]); err != nil {
			return err
		}
		return w.writeRaw(magic)
	}

	binary.LittleEndian.PutUint64(w.tmp[8:], uint64(bloomOffset))
	if err := w.writeRaw(w.tmp[:16]); err != nil {
		return err
	}
	return w.writeRaw(magicBloom)
}

func (w *Writer) writeRaw(p []byte) error {
	n, err := w.w.Write(p)
	w.block.Offset += int64(n)
	return err
}

func (w *Writer) flush() error {
	if len(w.buf) == 0 {
		return nil
	}

	for _, o := range w.soffs {
		if o > 0 {
			binary.LittleEndian.PutUint32(w.tmp, uint32(o))
			w.buf = append(w.buf, w.tmp[:4]...)
		}
	}
	binary.LittleEndian.PutUint32(w.tmp, uint32(len(w.soffs)))
	w.buf = append(w.buf, w.tmp[:4]...)

	var block []byte
	switch w.o.Compression {
	case SnappyCompression:
		w.cmp = snappy.Encode(w.cmp[:cap(w.cmp)], w.buf)
		block = w.pickBlock(blockSnappyCompression)
	case ZstdCompression:
		w.cmp = zstdEnc.EncodeAll(w.buf, w.cmp[:0])
		block = w.pickBlock(blockZstdCompression)
	default:
		block = append(w.buf, blockNoCompression)
	}

	w.index = append(w.index, w.block)
	w.buf = w.buf[:0]
	w.soffs = w.soffs[:0]
	w.blen = 0

	return w.writeRaw(block)
}

// pickBlock returns w.cmp tagged with codec if it saved at least 25%,
// otherwise the uncompressed buffer.
func (w *Writer) pickBlock(codec byte) []byte {
	if len(w.cmp) < len(w.buf)-len(w.buf)/4 {
		return append(w.cmp, codec)
	}
	return append(w.buf, blockNoCompression)
}
