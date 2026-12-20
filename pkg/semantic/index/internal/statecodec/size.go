package statecodec

import (
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
)

func indexStateSize(value Source, limits Limits) (uint64, error) {
	header := value.Header()
	if header.SegmentCount > limits.MaxSegments {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "state segment count %d exceeds limit %d", header.SegmentCount, limits.MaxSegments)
	}
	if uint64(header.SegmentCount) > math.MaxUint32 {
		return 0, record.ErrLimitExceeded
	}
	c := header.Config
	encodedSize := uint64(fixedEncodedSize)
	if err := validateConfigWireAndSize(c, header.Pipeline, limits, &encodedSize); err != nil {
		return 0, err
	}
	if c.Dimensions > limits.MaxDimensions {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored dimensions %d exceed MaxDimensions=%d", c.Dimensions, limits.MaxDimensions)
	}
	if c.MaxLiveVectors > limits.MaxVectors {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored MaxLiveVectors=%d exceeds MaxVectors=%d", c.MaxLiveVectors, limits.MaxVectors)
	}
	if c.MaxStaleVectors > limits.MaxVectors-c.MaxLiveVectors {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored MaxLiveVectors=%d plus MaxStaleVectors=%d exceeds MaxVectors=%d", c.MaxLiveVectors, c.MaxStaleVectors, limits.MaxVectors)
	}
	if c.MaxSegments > limits.MaxSegments {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "state max segments %d exceed limit %d", c.MaxSegments, limits.MaxSegments)
	}
	if c.MaxChunksPerDocument > limits.MaxChunksPerDocument {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored chunks per document limit %d exceeds MaxChunksPerDocument=%d", c.MaxChunksPerDocument, limits.MaxChunksPerDocument)
	}
	if c.MaxQueryChunks > limits.MaxQueryChunks {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored query chunk limit %d exceeds MaxQueryChunks=%d", c.MaxQueryChunks, limits.MaxQueryChunks)
	}
	if c.MaxResults > limits.MaxK {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored MaxResults=%d exceeds MaxK=%d", c.MaxResults, limits.MaxK)
	}
	if c.MaxCandidateChunks > limits.MaxK {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored MaxCandidateChunks=%d exceeds MaxK=%d", c.MaxCandidateChunks, limits.MaxK)
	}
	dimensions := uint64(c.Dimensions)
	maxPhysicalVectors := uint64(c.MaxLiveVectors) + uint64(c.MaxStaleVectors)
	if dimensions > math.MaxUint64/4 || (dimensions != 0 && maxPhysicalVectors > math.MaxUint64/(dimensions*4)) {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "state maximum vector bytes overflow uint64")
	}
	vectorBytes := maxPhysicalVectors * dimensions * 4
	if vectorBytes > limits.MaxVectorBytes {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored vector capacity %d bytes exceeds MaxVectorBytes=%d", vectorBytes, limits.MaxVectorBytes)
	}
	if c.MaxEfSearch > limits.MaxEfSearch {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored EfSearch ceiling %d exceeds MaxEfSearch=%d", c.MaxEfSearch, limits.MaxEfSearch)
	}
	if c.MaxVisitLimit > limits.MaxVisitLimit {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "stored VisitLimit ceiling %d exceeds MaxVisitLimit=%d", c.MaxVisitLimit, limits.MaxVisitLimit)
	}
	totalRows := 0
	documents := make(map[string]struct{})
	for segmentIndex := range header.SegmentCount {
		segment := value.Segment(segmentIndex)
		documentChunks := make(map[string]int)
		if !record.AccumulateEncodedSize(&encodedSize, stateSegmentFixedSize) || uint64(len(segment.LivenessWords)) > math.MaxUint64/record.Uint64Size || !record.AccumulateEncodedSize(&encodedSize, uint64(len(segment.LivenessWords))*record.Uint64Size) {
			return 0, record.ErrLimitExceeded
		}
		if segment.RowCount < 0 || segment.RowCount > limits.MaxVectors-totalRows || uint64(segment.RowCount) > math.MaxUint32 {
			return 0, record.CodecErrorf(record.ErrLimitExceeded, "state segment %d raises total row count above limit %d", segmentIndex, limits.MaxVectors)
		}
		if err := ordinalset.ValidateWords(uint32(segment.RowCount), segment.LivenessWords); err != nil {
			return 0, record.CodecErrorf(record.ErrCorrupt, "state segment %d liveness: %v", segmentIndex, err)
		}
		for rowIndex := range segment.RowCount {
			row := value.Row(segmentIndex, rowIndex)
			if !record.AccumulateEncodedSize(&encodedSize, stateRowFixedSize) {
				return 0, record.ErrLimitExceeded
			}
			for _, text := range []string{row.ChunkID, row.DocID, row.Field} {
				if !utf8.ValidString(text) || len(text) > limits.MaxStringBytes || !record.AccumulateEncodedStringSize(&encodedSize, text) {
					return 0, record.ErrLimitExceeded
				}
			}
			documentID := row.DocID
			documentChunks[documentID]++
			if documentChunks[documentID] > limits.MaxChunksPerDocument {
				return 0, record.CodecErrorf(record.ErrLimitExceeded, "state segment %d document %q exceeds chunk limit %d", segmentIndex, row.DocID, limits.MaxChunksPerDocument)
			}
			if _, exists := documents[documentID]; !exists {
				if len(documents) >= limits.MaxDocuments {
					return 0, record.CodecErrorf(record.ErrLimitExceeded, "at least %d distinct documents exceed MaxDocuments=%d at segment %d row %d", uint64(len(documents))+1, limits.MaxDocuments, segmentIndex, rowIndex)
				}
				documents[documentID] = struct{}{}
			}
		}
		totalRows += segment.RowCount
	}
	if encodedSize > limits.MaxFileBytes {
		return 0, record.CodecErrorf(record.ErrLimitExceeded, "metadata size %d bytes exceeds MaxFileBytes=%d", encodedSize, limits.MaxFileBytes)
	}
	return encodedSize, nil
}

func validateConfigWireAndSize(
	c Config,
	pipeline *Pipeline,
	limits Limits,
	encodedSize *uint64,
) error {
	integerFields := []struct {
		name  string
		value int
	}{
		{name: "dimensions", value: c.Dimensions},
		{name: "max live vectors", value: c.MaxLiveVectors},
		{name: "max stale vectors", value: c.MaxStaleVectors},
		{name: "max segments", value: c.MaxSegments},
		{name: "max chunks per document", value: c.MaxChunksPerDocument},
		{name: "max documents per search", value: c.MaxResults},
		{name: "max chunk candidates", value: c.MaxCandidateChunks},
		{name: "max query chunks", value: c.MaxQueryChunks},
		{name: "HNSW max neighbors", value: c.MaxNeighbors},
		{name: "HNSW ef construction", value: c.EfConstruction},
		{name: "HNSW default ef search", value: c.EfSearch},
		{name: "HNSW max ef search", value: c.MaxEfSearch},
		{name: "HNSW default visit limit", value: c.VisitLimit},
		{name: "HNSW max visit limit", value: c.MaxVisitLimit},
	}
	for _, field := range integerFields {
		if field.value < 0 {
			return record.CodecErrorf(record.ErrCorrupt, "state config %s must be non-negative, got %d", field.name, field.value)
		}
		if uint64(field.value) > math.MaxUint32 {
			return record.CodecErrorf(record.ErrLimitExceeded, "state config %s value %d exceeds uint32", field.name, field.value)
		}
	}
	if pipeline != nil {
		pipeline := *pipeline
		pipelineIntegers := []struct {
			name  string
			value int
		}{
			{name: "model dimensions", value: pipeline.Dimensions},
			{name: "model context tokens", value: pipeline.ContextTokens},
			{name: "chunk target bytes", value: pipeline.TargetBytes},
			{name: "chunk max bytes", value: pipeline.MaxBytes},
			{name: "maximum encoding fields", value: pipeline.MaxFields},
		}
		for _, field := range pipelineIntegers {
			if field.value < 0 {
				return record.CodecErrorf(record.ErrCorrupt, "state pipeline config %s must be non-negative, got %d", field.name, field.value)
			}
			if uint64(field.value) > math.MaxUint32 {
				return record.CodecErrorf(record.ErrLimitExceeded, "state pipeline config %s value %d exceeds uint32", field.name, field.value)
			}
		}
		if pipeline.OverlapBytes < 0 || uint64(pipeline.OverlapBytes) > math.MaxUint32 {
			return record.CodecErrorf(record.ErrCorrupt, "state pipeline overlap must fit uint32")
		}
		if !record.AccumulateEncodedSize(encodedSize, statePipelineFixedSize) {
			return record.ErrLimitExceeded
		}
		for _, text := range []string{
			pipeline.ID,
			pipeline.Revision,
			pipeline.DocumentPrefix,
			pipeline.QueryPrefix,
		} {
			if !utf8.ValidString(text) || len(text) > limits.MaxStringBytes ||
				!record.AccumulateEncodedStringSize(encodedSize, text) {
				return record.ErrLimitExceeded
			}
		}
	}
	return nil
}

func validateLimits(c Limits) error {
	if err := c.ValidateStrings(); err != nil {
		return err
	}
	if c.MaxVectorBytes == 0 || c.MaxDimensions <= 0 || c.MaxVectors <= 0 ||
		c.MaxSegments <= 0 || c.MaxDocuments <= 0 || c.MaxChunksPerDocument <= 0 || c.MaxQueryChunks <= 0 ||
		c.MaxK <= 0 || c.MaxEfSearch <= 0 || c.MaxVisitLimit <= 0 {
		return record.ErrLimitExceeded
	}
	return nil
}
