package vector

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"math"
)

// WriteVectors writes exactly count prepared rows without retaining them or normalizing again.
// Discard the writer's contents on error.
func WriteVectors(ctx context.Context, w io.Writer, spec Spec, count int, rows iter.Seq2[Vector, error], limits FileLimits) (FileMetadata, error) {
	if rows == nil {
		return FileMetadata{}, fmt.Errorf("vector: nil row sequence")
	}
	frame, err := startSVEC(ctx, w, spec.Dimensions(), count, limits)
	if err != nil {
		return FileMetadata{}, err
	}
	out := bufio.NewWriterSize(frame, 64<<10)
	var raw []byte
	i := 0
	for row, err := range rows {
		if err != nil {
			return FileMetadata{}, err
		}
		if err := ctx.Err(); err != nil {
			return FileMetadata{}, err
		}
		if i >= count {
			return FileMetadata{}, fmt.Errorf("%w: more than %d rows", ErrDimensionMismatch, count)
		}
		if err := spec.ValidateVector(row); err != nil {
			return FileMetadata{}, fmt.Errorf("row %d: %w", i, err)
		}
		raw = raw[:0]
		for _, v := range row.components {
			raw = binary.LittleEndian.AppendUint32(raw, math.Float32bits(v))
		}
		if _, err := out.Write(raw); err != nil {
			return FileMetadata{}, err
		}
		i++
	}
	if i != count {
		return FileMetadata{}, fmt.Errorf("%w: got %d rows, want %d", ErrDimensionMismatch, i, count)
	}
	if err := ctx.Err(); err != nil {
		return FileMetadata{}, err
	}
	if err := out.Flush(); err != nil {
		return FileMetadata{}, err
	}
	ref, crc, err := frame.Finish()
	return FileMetadata{FileRef: ref, CRC32: crc}, err
}

// Scan visits canonical SVEC rows using bounded scratch. A row is valid only
// during visit. Callers must discard derived state if the final integrity
// checks fail and compare the returned identity with their expected FileRef.
func Scan(ctx context.Context, r io.Reader, size uint64, limits FileLimits, visit func(Ordinal, Vector) error) (FileMetadata, error) {
	if visit == nil {
		return FileMetadata{}, fmt.Errorf("vector: nil row visitor")
	}
	return readSVEC(ctx, r, size, limits, func(frame io.Reader, header []byte) error {
		spec, count, err := decodeVectorSpecAndCount(header, size, limits)
		if err != nil || count == 0 {
			return err
		}
		return scanRows(ctx, frame, spec, count, visit)
	})
}

// ReadMatrix reads canonical SVEC into the selected in-memory representation.
func ReadMatrix(ctx context.Context, r io.Reader, size uint64, limits FileLimits, representation Representation) (Matrix, FileMetadata, error) {
	if representation == Float32 {
		// Read reuses a byte buffer to decode successive blocks directly
		// into the final Float32 matrix.
		rows, meta, err := Read(ctx, r, size, limits)
		if err != nil {
			return nil, FileMetadata{}, err
		}
		return rows, meta, nil
	}
	if representation != Int8 {
		return nil, FileMetadata{}, fmt.Errorf("vector: unknown representation %d", representation)
	}
	var matrix *Int8Matrix
	meta, err := readSVEC(ctx, r, size, limits, func(frame io.Reader, header []byte) error {
		spec, count, err := decodeVectorSpecAndCount(header, size, limits)
		if err != nil {
			return err
		}
		matrix, err = newInt8Matrix(spec, count)
		if err != nil || count == 0 {
			return err
		}
		// scanRows reuses one Float32 row buffer. Store the codes and inverse
		// norm in the Int8 matrix before the next row overwrites that buffer.
		return scanRows(ctx, frame, spec, count, func(i Ordinal, row Vector) error {
			start := int(i) * spec.Dimensions()
			matrix.invNorms[i] = encodeInt8(row.components, matrix.components[start:start+spec.Dimensions()])
			return nil
		})
	})
	if err != nil {
		return nil, FileMetadata{}, err
	}
	return matrix, meta, nil
}

func scanRows(ctx context.Context, frame io.Reader, spec Spec, count int, visit func(Ordinal, Vector) error) error {
	input := bufio.NewReaderSize(frame, readBlockBytes)
	row := make([]float32, spec.Dimensions())
	raw := make([]byte, len(row)*float32ByteSize)
	for i := range count {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(input, raw); err != nil {
			return err
		}
		decodeFloats(row, raw)
		if err := validateStoredRow(spec, row); err != nil {
			return fmt.Errorf("%w: row %d: %w", ErrCorruptFile, i, err)
		}
		if err := visit(Ordinal(i), Vector{components: row}); err != nil {
			return err
		}
	}
	return nil
}
