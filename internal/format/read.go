package format

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"hash/crc32"
	"io"
)

var (
	ErrReadSize = errors.New("format: stream size mismatch")
	ErrChecksum = errors.New("format: checksum mismatch")
)

const maxStreamRead = 128 << 10 // bound context checks even for very large fields

// ReadFrame exposes only the body of a known-size record ending in an IEEE
// CRC32 footer. It hashes bytes as read, without owning the source. Call
// Finish once even after a decode error if integrity takes precedence.
type ReadFrame struct {
	ctx             context.Context
	src             io.Reader
	size, remaining uint64
	crc             hash.Hash32
	sha             hash.Hash
	readErr         error
}

// NewReadFrame requires a non-nil context and reader and a size >= CRC32Size.
func NewReadFrame(ctx context.Context, src io.Reader, size uint64) *ReadFrame {
	return &ReadFrame{
		ctx: ctx, src: src, size: size, remaining: size - CRC32Size,
		crc: crc32.NewIEEE(), sha: sha256.New(),
	}
}

func (f *ReadFrame) Read(p []byte) (int, error) {
	if f.remaining == 0 {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	p = p[:min(uint64(len(p)), f.remaining, maxStreamRead)]
	n, err := f.read(p)
	if n > 0 {
		f.remaining -= uint64(n)
		_, _ = f.crc.Write(p[:n])
		_, _ = f.sha.Write(p[:n])
	}
	return n, err
}

// Finish drains any unread body, reads the footer, and checks physical EOF.
// A CRC mismatch still returns the complete identity for callers that must
// check an expected SHA before CRC or decode errors.
func (f *ReadFrame) Finish() (FileRef, uint32, error) {
	if f.remaining != 0 {
		var scratch [32 << 10]byte
		for f.remaining != 0 {
			if _, err := f.Read(scratch[:]); err != nil {
				return FileRef{}, 0, streamError(err)
			}
		}
	}
	var footer [CRC32Size]byte
	for offset := 0; offset < len(footer); {
		n, err := f.read(footer[offset:])
		offset += n
		if err != nil && !(err == io.EOF && offset == len(footer)) {
			return FileRef{}, 0, streamError(err)
		}
	}
	var tail [1]byte
	n, err := f.read(tail[:])
	if err != nil && err != io.EOF {
		return FileRef{}, 0, err
	}
	if n != 0 {
		return FileRef{}, 0, ErrReadSize
	}
	if err := f.ctx.Err(); err != nil {
		return FileRef{}, 0, err
	}
	_, _ = f.sha.Write(footer[:])
	ref := FileRef{Size: f.size}
	f.sha.Sum(ref.SHA256[:0])
	checksum, _ := ReadCRC32(footer[:])
	if f.crc.Sum32() != checksum {
		return ref, checksum, ErrChecksum
	}
	return ref, checksum, nil
}

func (f *ReadFrame) read(p []byte) (int, error) {
	if f.readErr != nil {
		return 0, f.readErr
	}
	for range 100 {
		if err := f.ctx.Err(); err != nil {
			f.readErr = err
			return 0, err
		}
		n, err := f.src.Read(p)
		if canceled := f.ctx.Err(); canceled != nil && (err == nil || err == io.EOF) {
			err = canceled
		}
		if n != 0 || err != nil {
			// io.ReadFull may suppress an error when n == len(p). Keep it
			// for Finish rather than accepting a failed underlying read.
			f.readErr = err
			return n, err
		}
	}
	f.readErr = io.ErrNoProgress
	return 0, f.readErr
}

func streamError(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return ErrReadSize
	}
	return err
}
