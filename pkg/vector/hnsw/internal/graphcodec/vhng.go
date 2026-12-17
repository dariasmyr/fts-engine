// Package graphcodec reads and writes the VHNG binary format. It checks wire
// integrity and size limits; hnswgraph validates the decoded topology.
package graphcodec

import (
	"encoding/binary"
	"errors"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
)

var (
	ErrCorrupt            = errors.New("vector/hnsw: corrupt graph data")
	ErrUnsupportedVersion = errors.New("vector/hnsw: unsupported graph version")
	ErrLimitExceeded      = errors.New("vector/hnsw: graph limit exceeded")
)

const (
	graphMagic      = "VHNG"
	graphVersion    = uint16(2)
	graphHeaderSize = 128
	graphFooterSize = 4
	maxReadBuffer   = 64 << 10
)

type BuildInfo struct {
	BuildVersion          uint32
	LevelGeneratorVersion uint32
	MaxNeighbors          uint32
	LevelZeroMaxNeighbors uint32
	EfConstruction        uint32
	Seed                  uint64
}

// Record holds decoded wire metadata and newly allocated CSR slices. The
// caller can transfer those slices directly to hnswgraph for validation.
type Record struct {
	Dimensions uint32
	HasEntry   bool
	Entry      uint32
	MaxLevel   uint8

	Build   BuildInfo
	Vectors binio.FileRef

	Levels           []uint8
	Level0Offsets    []uint32
	Level0Links      []uint32
	UpperNodeOffsets []uint32
	UpperLinkOffsets []uint32
	UpperLinks       []uint32
}

type Metadata struct {
	binio.FileRef
	CRC32 uint32
}

type Limits struct {
	MaxGraphBytes uint64
	MaxVectors    uint64
	MaxLinks      uint64
	MaxDimensions uint64
	MaxLevel      uint64
}

func FileSize(nodes, level0, placements, upper uint64) (uint64, error) {
	graphSectionBytes, ok := encodedGraphSectionSize(
		nodes,
		level0,
		placements,
		upper,
	)
	if !ok {
		return 0, ErrLimitExceeded
	}
	fileSize, ok := binio.CheckedAddUint64(graphHeaderSize+graphFooterSize, graphSectionBytes)
	if !ok {
		return 0, ErrLimitExceeded
	}
	return fileSize, nil
}

func encodedGraphSectionSize(nodes, level0, placements, upper uint64) (uint64, bool) {
	words, ok := binio.CheckedAddUint64(nodes+1, level0)
	if !ok {
		return 0, false
	}
	for _, n := range []uint64{nodes + 1, placements + 1, upper} {
		words, ok = binio.CheckedAddUint64(words, n)
		if !ok {
			return 0, false
		}
	}
	bytes, ok := binio.CheckedMultiplyUint64(words, 4)
	if !ok {
		return 0, false
	}
	return binio.CheckedAddUint64(bytes, aligned4(nodes))
}

func aligned4(v uint64) uint64 { return (v + 3) &^ 3 }

func zero(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}

func putBuildInfo(dst []byte, info BuildInfo) {
	binary.LittleEndian.PutUint32(dst[0:4], info.BuildVersion)
	binary.LittleEndian.PutUint32(dst[4:8], info.LevelGeneratorVersion)
	binary.LittleEndian.PutUint32(dst[8:12], info.MaxNeighbors)
	binary.LittleEndian.PutUint32(dst[12:16], info.LevelZeroMaxNeighbors)
	binary.LittleEndian.PutUint32(dst[16:20], info.EfConstruction)
	binary.LittleEndian.PutUint64(dst[20:28], info.Seed)
}

func getBuildInfo(src []byte) BuildInfo {
	return BuildInfo{
		BuildVersion:          binary.LittleEndian.Uint32(src[0:4]),
		LevelGeneratorVersion: binary.LittleEndian.Uint32(src[4:8]),
		MaxNeighbors:          binary.LittleEndian.Uint32(src[8:12]),
		LevelZeroMaxNeighbors: binary.LittleEndian.Uint32(src[12:16]),
		EfConstruction:        binary.LittleEndian.Uint32(src[16:20]),
		Seed:                  binary.LittleEndian.Uint64(src[20:28]),
	}
}
