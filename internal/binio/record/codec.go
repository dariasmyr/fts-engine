// Package record encodes and decodes the shared binary framing of
// persistence records. It does not interpret record contents or open files.
package record

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
)

const (
	Uint8Size  = 1
	Uint16Size = 2
	Uint32Size = 4
	Uint64Size = 8

	wireMagicSize          = 4
	HeaderSize             = wireMagicSize + Uint16Size + Uint16Size
	ChecksumSize           = binio.CRC32Size
	StringLengthPrefixSize = Uint32Size
)

func CodecErrorf(category error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", category, fmt.Sprintf(format, args...))
}

func AccumulateEncodedSize(totalBytes *uint64, additionalBytes uint64) bool {
	if additionalBytes > math.MaxUint64-*totalBytes {
		return false
	}
	*totalBytes += additionalBytes
	return true
}

func AccumulateEncodedStringSize(totalBytes *uint64, value string) bool {
	return uint64(len(value)) <= math.MaxUint32 &&
		AccumulateEncodedSize(totalBytes, StringLengthPrefixSize+uint64(len(value)))
}

type Output struct {
	frame        *binio.WriteFrame
	buffer       *bufio.Writer
	expectedSize uint64
	limit        uint64
	size         uint64
	scalar       [Uint64Size]byte
	err          error
}

// NewOutput buffers fields in bounded blocks before writing and hashing them.
// expectedSize includes the checksum footer.
func NewOutput(writer io.Writer, magic string, version uint16, expectedSize uint64, limits Limits) *Output {
	e := &Output{expectedSize: expectedSize, limit: limits.MaxFileBytes}
	if err := limits.ValidateFile(); err != nil {
		e.err = err
		return e
	}
	if expectedSize > limits.MaxFileBytes {
		e.err = ErrLimitExceeded
		return e
	}
	if writer == nil || len(magic) != wireMagicSize || expectedSize < HeaderSize+ChecksumSize {
		e.err = ErrCorrupt
		return e
	}
	e.frame = binio.NewWriteFrame(writer)
	e.buffer = bufio.NewWriterSize(e.frame, int(min(expectedSize-ChecksumSize, 32<<10)))
	e.WriteBytes([]byte(magic))
	e.WriteUint16(version)
	e.WriteUint16(0)
	return e
}

func (e *Output) WriteBytes(value []byte) {
	if e.reserve(uint64(len(value))) {
		_, e.err = e.buffer.Write(value)
	}
}

func (e *Output) reserve(n uint64) bool {
	if e.err != nil {
		return false
	}
	if n > e.limit-ChecksumSize-e.size {
		e.err = ErrLimitExceeded
		return false
	}
	e.size += n
	return true
}

func (e *Output) WriteUint8(value uint8) {
	if e.reserve(Uint8Size) {
		e.err = e.buffer.WriteByte(value)
	}
}

func (e *Output) WriteUint16(value uint16) {
	e.WriteBytes(binary.LittleEndian.AppendUint16(e.scalar[:0], value))
}

func (e *Output) WriteUint32(value uint32) {
	e.WriteBytes(binary.LittleEndian.AppendUint32(e.scalar[:0], value))
}

func (e *Output) WriteUint64(value uint64) {
	e.WriteBytes(binary.LittleEndian.AppendUint64(e.scalar[:0], value))
}

func (e *Output) WriteString(value string, maxBytes int) {
	if e.err != nil {
		return
	}
	if !utf8.ValidString(value) || len(value) > maxBytes || uint64(len(value)) > math.MaxUint32 {
		e.err = ErrLimitExceeded
		return
	}
	e.WriteUint32(uint32(len(value)))
	if e.reserve(uint64(len(value))) {
		_, e.err = e.buffer.WriteString(value)
	}
}

func (e *Output) Err() error { return e.err }

// Finish checks the predicted size, flushes the body and writes the checksum.
func (e *Output) Finish() (binio.FileRef, error) {
	if e.err != nil {
		return binio.FileRef{}, e.err
	}
	if e.size+ChecksumSize != e.expectedSize {
		e.err = ErrCorrupt
		return binio.FileRef{}, e.err
	}
	if e.err = e.buffer.Flush(); e.err != nil {
		return binio.FileRef{}, e.err
	}
	ref, _, err := e.frame.Finish()
	e.err = err
	return ref, err
}

type Input struct {
	data           []byte // unread bytes, aliasing either the input slice or scratch
	reader         io.Reader
	scratch        []byte
	unread         int // body bytes not yet fetched from reader
	maxStringBytes int
	decodeErr      error
}

func NewInput(data []byte, magic string, version uint16, limits Limits) (*Input, error) {
	if err := limits.ValidateFile(); err != nil {
		return nil, err
	}
	if uint64(len(data)) > limits.MaxFileBytes {
		return nil, ErrLimitExceeded
	}
	if len(data) < HeaderSize+ChecksumSize {
		return nil, ErrCorrupt
	}

	body := data[:len(data)-ChecksumSize]
	if err := checkHeader(body[:HeaderSize], magic, version); err != nil {
		return nil, err
	}

	checksum, ok := binio.ReadCRC32(data[len(data)-ChecksumSize:])
	if !ok || binio.CRC32(body) != checksum {
		return nil, ErrCorrupt
	}

	return &Input{
		data:           body[HeaderSize:],
		maxStringBytes: limits.MaxStringBytes,
	}, nil
}

// NewStreamInput decodes fields from a known-size record body (the footer is
// not part of reader). The caller handles integrity before returning its result.
func NewStreamInput(reader io.Reader, bodySize int, magic string, version uint16, limits Limits) (*Input, error) {
	if err := limits.ValidateFile(); err != nil {
		return nil, err
	}
	if bodySize < HeaderSize {
		return nil, ErrCorrupt
	}
	if uint64(bodySize)+ChecksumSize > limits.MaxFileBytes {
		return nil, ErrLimitExceeded
	}
	d := &Input{
		reader: reader, scratch: make([]byte, min(bodySize, 64<<10)), unread: bodySize,
		maxStringBytes: limits.MaxStringBytes,
	}
	header := d.take(HeaderSize)
	if d.Err() != nil {
		return nil, d.Err()
	}
	if err := checkHeader(header, magic, version); err != nil {
		return nil, err
	}
	return d, nil
}

func checkHeader(header []byte, magic string, version uint16) error {
	if string(header[:wireMagicSize]) != magic {
		return ErrCorrupt
	}
	if binary.LittleEndian.Uint16(header[wireMagicSize:]) != version {
		return ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint16(header[wireMagicSize+Uint16Size:]) != 0 {
		return ErrCorrupt
	}
	return nil
}

// take may alias the input buffer until the next decode operation. Callers
// must copy into the destination or convert to a string before then.
func (d *Input) take(size int) []byte {
	if d.decodeErr != nil {
		return nil
	}
	if size > len(d.data) {
		return d.refill(size)
	}
	data := d.data[:size]
	d.data = d.data[size:]
	return data
}

func (d *Input) refill(size int) []byte {
	remaining := len(d.data) + d.unread
	if size > remaining {
		d.decodeErr = ErrCorrupt
		return nil
	}
	buf := d.scratch[:min(remaining, len(d.scratch))]
	if size > len(buf) {
		// A string may exceed the block size. Its size was bounded before
		// allocation; keep the reusable block small for subsequent fields.
		buf = make([]byte, size)
	}
	copied := copy(buf, d.data)
	_, d.decodeErr = io.ReadFull(d.reader, buf[copied:])
	if d.decodeErr != nil {
		return nil
	}
	d.data = buf[size:]
	d.unread -= len(buf) - copied
	return buf[:size]
}

func (d *Input) ReadInto(dst []byte) { copy(dst, d.take(len(dst))) }

func (d *Input) ReadUint8() uint8 {
	data := d.take(Uint8Size)
	if data == nil {
		return 0
	}
	return data[0]
}

func (d *Input) ReadUint16() uint16 {
	data := d.take(Uint16Size)
	if data == nil {
		return 0
	}
	return binary.LittleEndian.Uint16(data)
}

func (d *Input) ReadUint32() uint32 {
	data := d.take(Uint32Size)
	if data == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(data)
}

func (d *Input) ReadUint64() uint64 {
	data := d.take(Uint64Size)
	if data == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(data)
}

func (d *Input) ReadString() string {
	size := uint64(d.ReadUint32())
	if d.decodeErr != nil {
		return ""
	}
	if d.maxStringBytes <= 0 || size > uint64(d.maxStringBytes) {
		d.decodeErr = CodecErrorf(ErrLimitExceeded, "string size %d bytes exceeds MaxStringBytes=%d", size, d.maxStringBytes)
		return ""
	}
	if size > uint64(len(d.data)+d.unread) {
		d.decodeErr = ErrCorrupt
		return ""
	}
	value := string(d.take(int(size)))
	if !utf8.ValidString(value) {
		d.decodeErr = ErrCorrupt
		return ""
	}
	return value
}

func (d *Input) Done() error {
	if d.decodeErr != nil {
		return d.decodeErr
	}
	if len(d.data)+d.unread != 0 {
		return ErrCorrupt
	}
	return nil
}

func (d *Input) Remaining() int {
	if d.decodeErr != nil {
		return 0
	}
	return len(d.data) + d.unread
}

func (d *Input) Err() error { return d.decodeErr }

// RejectCorrupt records a format-specific invalid field.
func (d *Input) RejectCorrupt() { d.decodeErr = ErrCorrupt }
