// Package recordcodec encodes and decodes the shared binary framing of
// persistence records. It does not interpret record contents or open files.
package recordcodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
)

const (
	Uint8Size  = 1
	Uint16Size = 2
	Uint32Size = 4
	Uint64Size = 8

	wireMagicSize          = 4
	HeaderSize             = wireMagicSize + Uint16Size + Uint16Size
	ChecksumSize           = format.CRC32Size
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
	return AccumulateEncodedSize(totalBytes, StringLengthPrefixSize+uint64(len(value)))
}

type Encoder struct {
	buffer bytes.Buffer
	limit  uint64
	err    error
}

func NewEncoder(magic string, version uint16, expectedSize uint64, limits Limits) *Encoder {
	e := &Encoder{limit: limits.MaxFileBytes}
	if err := limits.ValidateFile(); err != nil {
		e.err = err
		return e
	}
	if expectedSize > limits.MaxFileBytes {
		e.err = ErrLimitExceeded
		return e
	}
	if expectedSize <= uint64(math.MaxInt) {
		e.buffer.Grow(int(expectedSize))
	}
	e.WriteBytes([]byte(magic))
	e.WriteUint16(version)
	e.WriteUint16(0)
	return e
}

func (e *Encoder) WriteBytes(value []byte) {
	if e.err != nil {
		return
	}
	currentSize := uint64(e.buffer.Len())
	if currentSize > e.limit || uint64(len(value)) > e.limit-currentSize {
		e.err = ErrLimitExceeded
		return
	}
	_, e.err = e.buffer.Write(value)
}

func (e *Encoder) WriteUint8(value uint8) { e.WriteBytes([]byte{value}) }

func (e *Encoder) WriteUint16(value uint16) {
	var data [Uint16Size]byte
	binary.LittleEndian.PutUint16(data[:], value)
	e.WriteBytes(data[:])
}

func (e *Encoder) WriteUint32(value uint32) {
	var data [Uint32Size]byte
	binary.LittleEndian.PutUint32(data[:], value)
	e.WriteBytes(data[:])
}

func (e *Encoder) WriteUint64(value uint64) {
	var data [Uint64Size]byte
	binary.LittleEndian.PutUint64(data[:], value)
	e.WriteBytes(data[:])
}

func (e *Encoder) WriteString(value string, maxBytes int) {
	if !utf8.ValidString(value) || len(value) > maxBytes || uint64(len(value)) > math.MaxUint32 {
		e.err = ErrLimitExceeded
		return
	}
	e.WriteUint32(uint32(len(value)))
	e.WriteBytes([]byte(value))
}

func (e *Encoder) Finish() ([]byte, format.FileRef, error) {
	if e.err != nil {
		return nil, format.FileRef{}, e.err
	}
	checksum := format.CRC32(e.buffer.Bytes())
	e.WriteUint32(checksum)
	if e.err != nil {
		return nil, format.FileRef{}, e.err
	}
	data := e.buffer.Bytes()
	return data, format.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}, nil
}

type Decoder struct {
	data           []byte
	offset         int
	maxStringBytes int
	decodeErr      error
}

func NewDecoder(data []byte, magic string, version uint16, limits Limits) (*Decoder, error) {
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
	if string(body[:wireMagicSize]) != magic {
		return nil, ErrCorrupt
	}
	if binary.LittleEndian.Uint16(body[wireMagicSize:wireMagicSize+Uint16Size]) != version {
		return nil, ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint16(body[wireMagicSize+Uint16Size:HeaderSize]) != 0 {
		return nil, ErrCorrupt
	}

	checksum, ok := format.ReadCRC32(data[len(data)-ChecksumSize:])
	if !ok || format.CRC32(body) != checksum {
		return nil, ErrCorrupt
	}

	return &Decoder{
		data:           body,
		offset:         HeaderSize,
		maxStringBytes: limits.MaxStringBytes,
	}, nil
}

func (d *Decoder) ReadBytes(size int) []byte {
	if d.decodeErr != nil {
		return nil
	}
	if size < 0 || size > len(d.data)-d.offset {
		d.decodeErr = ErrCorrupt
		return nil
	}
	value := d.data[d.offset : d.offset+size]
	d.offset += size
	return value
}

func (d *Decoder) ReadUint8() uint8 {
	data := d.ReadBytes(Uint8Size)
	if data == nil {
		return 0
	}
	return data[0]
}

func (d *Decoder) ReadUint16() uint16 {
	data := d.ReadBytes(Uint16Size)
	if data == nil {
		return 0
	}
	return binary.LittleEndian.Uint16(data)
}

func (d *Decoder) ReadUint32() uint32 {
	data := d.ReadBytes(Uint32Size)
	if data == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(data)
}

func (d *Decoder) ReadUint64() uint64 {
	data := d.ReadBytes(Uint64Size)
	if data == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(data)
}

func (d *Decoder) ReadString() string {
	size := uint64(d.ReadUint32())
	if d.decodeErr != nil {
		return ""
	}
	if d.maxStringBytes <= 0 || size > uint64(d.maxStringBytes) {
		d.decodeErr = ErrLimitExceeded
		return ""
	}
	if size > uint64(len(d.data)-d.offset) {
		d.decodeErr = ErrCorrupt
		return ""
	}
	value := string(d.ReadBytes(int(size)))
	if !utf8.ValidString(value) {
		d.decodeErr = ErrCorrupt
		return ""
	}
	return value
}

func (d *Decoder) Done() error {
	if d.decodeErr != nil {
		return d.decodeErr
	}
	if d.offset != len(d.data) {
		return ErrCorrupt
	}
	return nil
}

func (d *Decoder) Remaining() int {
	if d.decodeErr != nil {
		return 0
	}
	return len(d.data) - d.offset
}

func (d *Decoder) Err() error { return d.decodeErr }

// RejectCorrupt records a format-specific invalid field.
func (d *Decoder) RejectCorrupt() { d.decodeErr = ErrCorrupt }
