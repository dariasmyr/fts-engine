package graph

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Read decodes wire metadata and CSR data without validating graph topology.
func Read(ctx context.Context, data []byte, limits Limits) (Record, Metadata, error) {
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
	if uint64(len(data)) > limits.MaxGraphBytes {
		return Record{}, Metadata{}, ErrLimitExceeded
	}
	if len(data) < graphHeaderSize+graphFooterSize || string(data[:4]) != graphMagic {
		return Record{}, Metadata{}, ErrCorrupt
	}
	if binary.LittleEndian.Uint16(data[4:6]) != graphVersion {
		return Record{}, Metadata{}, ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint16(data[6:8]) != graphHeaderSize || data[15] != 0 || !zero(data[52:56]) || !zero(data[109:112]) {
		return Record{}, Metadata{}, ErrCorrupt
	}

	checksum := binary.LittleEndian.Uint32(data[len(data)-graphFooterSize:])
	crc, identity := crc32.NewIEEE(), sha256.New()
	for offset := 0; offset < len(data); offset += maxReadBuffer {
		if err := ctx.Err(); err != nil {
			return Record{}, Metadata{}, err
		}
		end := min(offset+maxReadBuffer, len(data))
		_, _ = identity.Write(data[offset:end])
		if offset < len(data)-graphFooterSize {
			_, _ = crc.Write(data[offset:min(end, len(data)-graphFooterSize)])
		}
	}
	if checksum != crc.Sum32() {
		return Record{}, Metadata{}, ErrCorrupt
	}

	decoded := Record{
		Dimensions:    binary.LittleEndian.Uint32(data[8:12]),
		Metric:        data[12],
		Normalization: data[13],
		HasEntry:      data[14] == 1,
		Entry:         binary.LittleEndian.Uint32(data[20:24]),
		Build:         getBuildInfo(data[24:52]),
		Vectors:       format.FileRef{Size: binary.LittleEndian.Uint64(data[56:64])},
		MaxLevel:      data[108],
	}
	copy(decoded.Vectors.SHA256[:], data[64:96])
	if data[14] > 1 || !decoded.Vectors.Valid() {
		return Record{}, Metadata{}, ErrCorrupt
	}

	nodes := uint64(binary.LittleEndian.Uint32(data[16:20]))
	level0 := uint64(binary.LittleEndian.Uint32(data[96:100]))
	placements := uint64(binary.LittleEndian.Uint32(data[100:104]))
	upper := uint64(binary.LittleEndian.Uint32(data[104:108]))
	if nodes > limits.MaxVectors || decoded.Dimensions == 0 || uint64(decoded.Dimensions) > limits.MaxDimensions ||
		level0 > limits.MaxLinks || upper > limits.MaxLinks || level0+upper > limits.MaxLinks {
		return Record{}, Metadata{}, ErrLimitExceeded
	}
	if nodes == 0 {
		if decoded.HasEntry || decoded.Entry != 0 || decoded.MaxLevel != 0xff {
			return Record{}, Metadata{}, ErrCorrupt
		}
	} else if !decoded.HasEntry || uint64(decoded.Entry) >= nodes || uint64(decoded.MaxLevel) > limits.MaxLevel {
		return Record{}, Metadata{}, ErrCorrupt
	}

	graphSectionBytes, ok := encodedGraphSectionSize(nodes, level0, placements, upper)
	if !ok || binary.LittleEndian.Uint64(data[112:120]) != graphSectionBytes ||
		binary.LittleEndian.Uint64(data[120:128]) != uint64(len(data)) {
		return Record{}, Metadata{}, ErrCorrupt
	}
	if uint64(len(data)) != graphHeaderSize+graphSectionBytes+graphFooterSize {
		return Record{}, Metadata{}, ErrCorrupt
	}

	decoded.Levels = make([]uint8, int(nodes))
	decoded.Level0Offsets = make([]uint32, int(nodes)+1)
	decoded.Level0Links = make([]uint32, int(level0))
	decoded.UpperNodeOffsets = make([]uint32, int(nodes)+1)
	decoded.UpperLinkOffsets = make([]uint32, int(placements)+1)
	decoded.UpperLinks = make([]uint32, int(upper))

	offset := graphHeaderSize
	copy(decoded.Levels, data[offset:offset+int(nodes)])
	offset += int(aligned4(nodes))
	if !zero(data[graphHeaderSize+int(nodes) : offset]) {
		return Record{}, Metadata{}, ErrCorrupt
	}
	var err error
	for _, section := range []*[]uint32{
		&decoded.Level0Offsets,
		&decoded.Level0Links,
		&decoded.UpperNodeOffsets,
		&decoded.UpperLinkOffsets,
		&decoded.UpperLinks,
	} {
		offset, err = readUint32s(data, offset, *section)
		if err != nil {
			return Record{}, Metadata{}, err
		}
	}
	if offset != len(data)-graphFooterSize {
		return Record{}, Metadata{}, ErrCorrupt
	}

	var digest [sha256.Size]byte
	copy(digest[:], identity.Sum(nil))
	return decoded, Metadata{
		FileRef: format.FileRef{Size: uint64(len(data)), SHA256: digest},
		CRC32:   checksum,
	}, nil
}

func readUint32s(data []byte, offset int, values []uint32) (int, error) {
	end := offset + len(values)*4
	if offset < 0 || end < offset || end > len(data) {
		return 0, ErrCorrupt
	}
	for i := range values {
		values[i] = binary.LittleEndian.Uint32(data[offset+i*4:])
	}
	return end, nil
}
