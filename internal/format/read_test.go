package format

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/iotest"
)

func TestReadFrame(t *testing.T) {
	body := []byte("frame body")
	crc := CRC32(body)
	wire := binary.LittleEndian.AppendUint32(slices.Clone(body), crc)
	broke := errors.New("underlying read failed")
	for _, tt := range []struct {
		name   string
		reader io.Reader
		want   error
	}{
		{name: "short reads", reader: iotest.OneByteReader(bytes.NewReader(wire))},
		{name: "bytes with eof", reader: iotest.DataErrReader(bytes.NewReader(wire))},
		{name: "truncated body", reader: bytes.NewReader(wire[:2]), want: ErrReadSize},
		{name: "truncated footer", reader: bytes.NewReader(wire[:len(wire)-1]), want: ErrReadSize},
		{name: "unexpected eof", reader: &terminalErrorReader{data: wire[:len(wire)-1], err: io.ErrUnexpectedEOF}, want: ErrReadSize},
		{name: "tail", reader: bytes.NewReader(append(slices.Clone(wire), 0)), want: ErrReadSize},
		{name: "bad crc", reader: bytes.NewReader(append(slices.Clone(wire[:len(wire)-1]), wire[len(wire)-1]^1)), want: ErrChecksum},
		{name: "error with full body", reader: &terminalErrorReader{data: body, err: broke}, want: broke},
		{name: "error with full footer", reader: &terminalErrorReader{data: wire, err: broke}, want: broke},
		{name: "no progress", reader: emptyReader{}, want: io.ErrNoProgress},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := NewReadFrame(t.Context(), tt.reader, uint64(len(wire)))
			// Simulate a decoder that stops early; the finish must still
			// check physical length and hash the rest of the frame.
			got := make([]byte, len(body))
			_, _ = io.ReadFull(f, got)
			ref, gotCRC, err := f.Finish()
			if !errors.Is(err, tt.want) {
				t.Fatalf("Finish() error = %v, want %v", err, tt.want)
			}
			if tt.want == nil && (gotCRC != crc || ref.SHA256 != sha256.Sum256(wire) || ref.Size != uint64(len(wire)) || !bytes.Equal(got, body)) {
				t.Fatalf("unexpected result: %q, %+v, %x", got, ref, gotCRC)
			}
			if tt.want == ErrChecksum && !ref.Valid() {
				t.Fatal("bad CRC did not return the identity for SHA verification")
			}
		})
	}
	drain := NewReadFrame(t.Context(), bytes.NewReader(wire), uint64(len(wire)))
	if ref, _, err := drain.Finish(); err != nil || ref.SHA256 != sha256.Sum256(wire) {
		t.Fatalf("Finish() with unread body = %+v, %v", ref, err)
	}
}

func TestReadFrameCancellationDuringRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	reader := readerFunc(func(p []byte) (int, error) {
		cancel()
		return len(p), nil
	})
	frame := NewReadFrame(ctx, reader, 12)
	if n, err := frame.Read(make([]byte, 8)); n != 8 || !errors.Is(err, context.Canceled) {
		t.Fatalf("Read() = %d, %v", n, err)
	}
	if _, _, err := frame.Finish(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Finish() = %v, want cancellation", err)
	}
}

type terminalErrorReader struct {
	data []byte
	err  error
}

func (r *terminalErrorReader) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, r.err
	}
	return n, nil
}

type emptyReader struct{}

func (emptyReader) Read([]byte) (int, error) { return 0, nil }

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
