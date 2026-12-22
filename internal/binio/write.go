package binio

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"hash/crc32"
	"io"
)

// WriteAll writes all data or returns the writer error. Writers that report no
// progress or an invalid byte count fail with io.ErrShortWrite.
func WriteAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// WriteFrame writes a body followed by its little-endian IEEE CRC32. The
// returned file identity covers both. Call Finish once, after all body writes
// succeed. Buffering and file ownership belong to the caller.
type WriteFrame struct {
	writer   io.Writer
	identity hash.Hash
	crc      hash.Hash32
	size     uint64
}

func NewWriteFrame(writer io.Writer) *WriteFrame {
	return &WriteFrame{writer: writer, identity: sha256.New(), crc: crc32.NewIEEE()}
}

func (w *WriteFrame) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	if n < 0 || n > len(data) {
		n = 0
	}
	if err != nil {
		return n, err
	}
	if n != len(data) {
		return n, io.ErrShortWrite
	}
	_, _ = w.crc.Write(data)
	_, _ = w.identity.Write(data)
	w.size += uint64(n)
	return n, nil
}

func (w *WriteFrame) Finish() (FileRef, uint32, error) {
	checksum := w.crc.Sum32()
	var footer [CRC32Size]byte
	binary.LittleEndian.PutUint32(footer[:], checksum)
	n, err := w.writer.Write(footer[:])
	if err != nil {
		return FileRef{}, 0, err
	}
	if n != len(footer) {
		return FileRef{}, 0, io.ErrShortWrite
	}
	_, _ = w.identity.Write(footer[:])
	ref := FileRef{Size: w.size + CRC32Size}
	w.identity.Sum(ref.SHA256[:0])
	return ref, checksum, nil
}
