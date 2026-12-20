package graphcodec

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// ReadFrom decodes wire metadata and CSR data without validating graph topology.
func ReadFrom(ctx context.Context, reader io.Reader, size uint64, limits Limits) (Record, Metadata, error) {
	if ctx == nil {
		return Record{}, Metadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Record{}, Metadata{}, err
	}
	if limits.MaxGraphBytes == 0 || limits.MaxVectors == 0 || limits.MaxLinks == 0 ||
		limits.MaxDimensions == 0 || limits.MaxLevel == 0 {
		return Record{}, Metadata{}, ErrLimitExceeded
	}
	if size > limits.MaxGraphBytes {
		return Record{}, Metadata{}, fmt.Errorf("%w: bytes=%d, MaxGraphBytes=%d", ErrLimitExceeded, size, limits.MaxGraphBytes)
	}
	if reader == nil || size < graphHeaderSize+graphFooterSize {
		return Record{}, Metadata{}, ErrCorrupt
	}
	frame := binio.NewReadFrame(ctx, reader, size)
	var header [graphHeaderSize]byte
	_, headerErr := io.ReadFull(frame, header[:])
	if headerErr == nil {
		headerErr = validateReadHeader(header[:])
	}
	var decoded Record
	var decodeErr error
	if headerErr == nil {
		decoded, decodeErr = readGraph(frame, header[:], size, limits)
	}
	ref, checksum, err := frame.Finish()
	if err == binio.ErrReadSize {
		return Record{}, Metadata{}, ErrCorrupt
	}
	if err != nil && err != binio.ErrChecksum {
		return Record{}, Metadata{}, err
	}
	if headerErr != nil {
		return Record{}, Metadata{}, headerErr
	}
	if err == binio.ErrChecksum {
		return Record{}, Metadata{}, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	if decodeErr != nil {
		return Record{}, Metadata{}, decodeErr
	}
	return decoded, Metadata{FileRef: ref, CRC32: checksum}, nil
}

func validateReadHeader(data []byte) error {
	if string(data[:4]) != graphMagic {
		return ErrCorrupt
	}
	if version := binary.LittleEndian.Uint16(data[4:6]); version != graphVersion {
		return fmt.Errorf("%w: VHNG %d, supported %d", ErrUnsupportedVersion, version, graphVersion)
	}
	if data[12] != binio.VectorMetricCosine || data[13] != binio.VectorNormalizationUnitLength {
		return ErrCorrupt
	}
	if binary.LittleEndian.Uint16(data[6:8]) != graphHeaderSize || data[15] != 0 || !zero(data[52:56]) || !zero(data[109:112]) {
		return ErrCorrupt
	}
	return nil
}

func readGraph(reader io.Reader, data []byte, size uint64, limits Limits) (Record, error) {
	decoded := Record{
		Dimensions: binary.LittleEndian.Uint32(data[8:12]),
		HasEntry:   data[14] == 1,
		Entry:      binary.LittleEndian.Uint32(data[20:24]),
		Build:      getBuildInfo(data[24:52]),
		Vectors:    binio.FileRef{Size: binary.LittleEndian.Uint64(data[56:64])},
		MaxLevel:   data[108],
	}
	copy(decoded.Vectors.SHA256[:], data[64:96])
	if data[14] > 1 || !decoded.Vectors.Valid() {
		return Record{}, ErrCorrupt
	}

	nodes := uint64(binary.LittleEndian.Uint32(data[16:20]))
	level0 := uint64(binary.LittleEndian.Uint32(data[96:100]))
	placements := uint64(binary.LittleEndian.Uint32(data[100:104]))
	upper := uint64(binary.LittleEndian.Uint32(data[104:108]))
	if nodes > limits.MaxVectors {
		return Record{}, fmt.Errorf("%w: nodes %d exceed MaxVectors=%d", ErrLimitExceeded, nodes, limits.MaxVectors)
	}
	if decoded.Dimensions == 0 || uint64(decoded.Dimensions) > limits.MaxDimensions {
		return Record{}, fmt.Errorf("%w: dimensions %d outside [1, MaxDimensions=%d]", ErrLimitExceeded, decoded.Dimensions, limits.MaxDimensions)
	}
	links := level0 + upper
	if links > limits.MaxLinks {
		return Record{}, fmt.Errorf("%w: directed links %d exceed MaxLinks=%d", ErrLimitExceeded, links, limits.MaxLinks)
	}
	if nodes == 0 {
		if decoded.HasEntry || decoded.Entry != 0 || decoded.MaxLevel != 0xff {
			return Record{}, ErrCorrupt
		}
	} else if !decoded.HasEntry || uint64(decoded.Entry) >= nodes || uint64(decoded.MaxLevel) > limits.MaxLevel {
		return Record{}, ErrCorrupt
	}

	graphSectionBytes, ok := encodedGraphSectionSize(nodes, level0, placements, upper)
	if !ok || binary.LittleEndian.Uint64(data[112:120]) != graphSectionBytes ||
		binary.LittleEndian.Uint64(data[120:128]) != size {
		return Record{}, ErrCorrupt
	}
	if size != graphHeaderSize+graphSectionBytes+graphFooterSize {
		return Record{}, ErrCorrupt
	}
	if graphSectionBytes > uint64(math.MaxInt) {
		// Also bounds each typed slice's byte size, including count+1 offsets.
		return Record{}, ErrLimitExceeded
	}

	decoded.Levels = make([]uint8, int(nodes))
	decoded.Level0Offsets = make([]uint32, int(nodes)+1)
	decoded.Level0Links = make([]uint32, int(level0))
	decoded.UpperNodeOffsets = make([]uint32, int(nodes)+1)
	decoded.UpperLinkOffsets = make([]uint32, int(placements)+1)
	decoded.UpperLinks = make([]uint32, int(upper))

	for start := 0; start < len(decoded.Levels); {
		end := start + min(maxReadBuffer, len(decoded.Levels)-start)
		if _, err := io.ReadFull(reader, decoded.Levels[start:end]); err != nil {
			return Record{}, err
		}
		start = end
	}
	var padding [3]byte
	if _, err := io.ReadFull(reader, padding[:aligned4(nodes)-nodes]); err != nil {
		return Record{}, err
	}
	if !zero(padding[:]) {
		return Record{}, ErrCorrupt
	}
	block := make([]byte, min(maxReadBuffer, graphSectionBytes))
	for _, section := range [][]uint32{
		decoded.Level0Offsets,
		decoded.Level0Links,
		decoded.UpperNodeOffsets,
		decoded.UpperLinkOffsets,
		decoded.UpperLinks,
	} {
		if err := readUint32s(reader, block, section); err != nil {
			return Record{}, err
		}
	}
	return decoded, nil
}

func readUint32s(reader io.Reader, block []byte, values []uint32) error {
	for len(values) != 0 {
		n := min(len(values), len(block)/4)
		data := block[:n*4]
		if _, err := io.ReadFull(reader, data); err != nil {
			return err
		}
		for i := range values[:n] {
			values[i] = binary.LittleEndian.Uint32(data[i*4:])
		}
		values = values[n:]
	}
	return nil
}
