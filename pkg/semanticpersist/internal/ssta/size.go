package ssta

import (
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

func indexStateSize(value IndexState, limits Config) (uint64, error) {
	if len(value.Segments) > limits.MaxSegments {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state segment count %d exceeds limit %d", len(value.Segments), limits.MaxSegments)
	}
	c := value.Config
	encodedSize := uint64(stateFixedEncodedSize)
	if err := validateConfigWireAndSize(c, value.Pipeline, limits, &encodedSize); err != nil {
		return 0, err
	}
	if c.Dimensions > limits.MaxDimensions {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state dimensions %d exceed limit %d", c.Dimensions, limits.MaxDimensions)
	}
	if c.Operational.Capacity.MaxLiveVectors > limits.MaxVectors {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state max live vectors %d exceed limit %d", c.Operational.Capacity.MaxLiveVectors, limits.MaxVectors)
	}
	if c.Operational.Capacity.MaxStaleVectors > limits.MaxVectors-c.Operational.Capacity.MaxLiveVectors {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state physical vector limit exceeds %d", limits.MaxVectors)
	}
	if c.Operational.Capacity.MaxSegments > limits.MaxSegments {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state max segments %d exceed limit %d", c.Operational.Capacity.MaxSegments, limits.MaxSegments)
	}
	if c.Operational.Ingestion.MaxChunksPerDocument > limits.MaxChunksPerDocument {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state max chunks per document %d exceed limit %d", c.Operational.Ingestion.MaxChunksPerDocument, limits.MaxChunksPerDocument)
	}
	if c.Operational.Search.MaxQueryChunks > limits.MaxQueryChunks {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state max query chunks %d exceed limit %d", c.Operational.Search.MaxQueryChunks, limits.MaxQueryChunks)
	}
	if c.Operational.Search.MaxResults > limits.MaxK {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state max documents per search %d exceed limit %d", c.Operational.Search.MaxResults, limits.MaxK)
	}
	if c.Operational.Search.MaxCandidateChunks > limits.MaxK {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state max chunk candidates %d exceed limit %d", c.Operational.Search.MaxCandidateChunks, limits.MaxK)
	}
	dimensions := uint64(c.Dimensions)
	maxPhysicalVectors := uint64(c.Operational.Capacity.MaxLiveVectors) + uint64(c.Operational.Capacity.MaxStaleVectors)
	if dimensions > math.MaxUint64/4 || (dimensions != 0 && maxPhysicalVectors > math.MaxUint64/(dimensions*4)) {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state maximum vector bytes overflow uint64")
	}
	vectorBytes := maxPhysicalVectors * dimensions * 4
	if vectorBytes > limits.MaxVectorBytes {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state maximum vector bytes %d exceed limit %d", vectorBytes, limits.MaxVectorBytes)
	}
	if c.Operational.Search.MaxEfSearch > limits.MaxEfSearch {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state HNSW max ef search %d exceeds limit %d", c.Operational.Search.MaxEfSearch, limits.MaxEfSearch)
	}
	if c.Operational.Search.MaxVisitLimit > limits.MaxVisitLimit {
		return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state HNSW max visit limit %d exceeds limit %d", c.Operational.Search.MaxVisitLimit, limits.MaxVisitLimit)
	}
	totalRows := 0
	documents := make(map[string]struct{})
	for segmentIndex, segment := range value.Segments {
		documentChunks := make(map[string]int)
		if !recordcodec.AccumulateEncodedSize(&encodedSize, stateSegmentFixedSize) || uint64(len(segment.LivenessWords)) > math.MaxUint64/recordcodec.Uint64Size || !recordcodec.AccumulateEncodedSize(&encodedSize, uint64(len(segment.LivenessWords))*recordcodec.Uint64Size) {
			return 0, recordcodec.ErrLimitExceeded
		}
		expectedWordCount := len(segment.Rows) / 64
		if len(segment.Rows)%64 != 0 {
			expectedWordCount++
		}
		if len(segment.LivenessWords) != expectedWordCount {
			return 0, recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "state segment %d has %d liveness words, want %d for %d rows", segmentIndex, len(segment.LivenessWords), expectedWordCount, len(segment.Rows))
		}
		if len(segment.Rows) > limits.MaxVectors-totalRows {
			return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state segment %d raises total row count above limit %d", segmentIndex, limits.MaxVectors)
		}
		if len(segment.LivenessWords) > 0 && len(segment.Rows)%64 != 0 && segment.LivenessWords[len(segment.LivenessWords)-1]>>uint(len(segment.Rows)%64) != 0 {
			return 0, recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "state segment %d has non-zero liveness bits beyond row count %d", segmentIndex, len(segment.Rows))
		}
		for rowIndex, row := range segment.Rows {
			if !recordcodec.AccumulateEncodedSize(&encodedSize, stateRowFixedSize) {
				return 0, recordcodec.ErrLimitExceeded
			}
			for _, text := range []string{string(row.Chunk.ID), string(row.Chunk.DocID), row.Chunk.Field} {
				if !utf8.ValidString(text) || len(text) > limits.MaxStringBytes || !recordcodec.AccumulateEncodedStringSize(&encodedSize, text) {
					return 0, recordcodec.ErrLimitExceeded
				}
			}
			if err := row.Chunk.ValidateMetadata(); err != nil {
				return 0, recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "state segment %d row %d reference: %v", segmentIndex, rowIndex, err)
			}
			documentID := string(row.Chunk.DocID)
			documentChunks[documentID]++
			if documentChunks[documentID] > limits.MaxChunksPerDocument {
				return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state segment %d document %q exceeds chunk limit %d", segmentIndex, row.Chunk.DocID, limits.MaxChunksPerDocument)
			}
			if _, exists := documents[documentID]; !exists {
				if len(documents) >= limits.MaxDocuments {
					return 0, recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state document count exceeds limit %d at segment %d row %d", limits.MaxDocuments, segmentIndex, rowIndex)
				}
				documents[documentID] = struct{}{}
			}
		}
		totalRows += len(segment.Rows)
	}
	if encodedSize > limits.MaxFileBytes {
		return 0, recordcodec.ErrLimitExceeded
	}
	return encodedSize, nil
}

func validateConfigWireAndSize(
	c index.Config,
	pipeline *service.PipelineConfig,
	limits Config,
	encodedSize *uint64,
) error {
	integerFields := []struct {
		name  string
		value int
	}{
		{name: "dimensions", value: c.Dimensions},
		{name: "max live vectors", value: c.Operational.Capacity.MaxLiveVectors},
		{name: "max stale vectors", value: c.Operational.Capacity.MaxStaleVectors},
		{name: "max segments", value: c.Operational.Capacity.MaxSegments},
		{name: "max chunks per document", value: c.Operational.Ingestion.MaxChunksPerDocument},
		{name: "max documents per search", value: c.Operational.Search.MaxResults},
		{name: "max chunk candidates", value: c.Operational.Search.MaxCandidateChunks},
		{name: "max chunks per document hit", value: c.Operational.Search.MaxChunksPerResult},
		{name: "max query chunks", value: c.Operational.Search.MaxQueryChunks},
		{name: "HNSW max neighbors", value: c.Build.MaxNeighbors},
		{name: "HNSW ef construction", value: c.Build.EfConstruction},
		{name: "HNSW default ef search", value: c.Operational.SearchDefaults.EfSearch},
		{name: "HNSW max ef search", value: c.Operational.Search.MaxEfSearch},
		{name: "HNSW default visit limit", value: c.Operational.SearchDefaults.VisitLimit},
		{name: "HNSW max visit limit", value: c.Operational.Search.MaxVisitLimit},
	}
	for _, field := range integerFields {
		if field.value < 0 {
			return recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "state config %s must be non-negative, got %d", field.name, field.value)
		}
		if uint64(field.value) > math.MaxUint32 {
			return recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state config %s value %d exceeds uint32", field.name, field.value)
		}
	}
	if pipeline != nil {
		pipeline := *pipeline
		pipelineIntegers := []struct {
			name  string
			value int
		}{
			{name: "model dimensions", value: pipeline.Model.Dimensions},
			{name: "model context tokens", value: pipeline.Model.ContextTokens},
			{name: "chunk target bytes", value: pipeline.Chunking.TargetBytes},
			{name: "chunk max bytes", value: pipeline.Chunking.MaxBytes},
			{name: "maximum encoding fields", value: pipeline.Limits.MaxFields},
		}
		for _, field := range pipelineIntegers {
			if field.value < 0 {
				return recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "state pipeline config %s must be non-negative, got %d", field.name, field.value)
			}
			if uint64(field.value) > math.MaxUint32 {
				return recordcodec.CodecErrorf(recordcodec.ErrLimitExceeded, "state pipeline config %s value %d exceeds uint32", field.name, field.value)
			}
		}
		if pipeline.Chunking.OverlapBytes < 0 || uint64(pipeline.Chunking.OverlapBytes) > math.MaxUint32 {
			return recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "state pipeline overlap must fit uint32")
		}
		if !recordcodec.AccumulateEncodedSize(encodedSize, statePipelineFixedSize) {
			return recordcodec.ErrLimitExceeded
		}
		for _, text := range []string{
			pipeline.Model.ID,
			pipeline.Model.Revision,
			pipeline.Model.DocumentPrefix,
			pipeline.Model.QueryPrefix,
		} {
			if !utf8.ValidString(text) || len(text) > limits.MaxStringBytes ||
				!recordcodec.AccumulateEncodedStringSize(encodedSize, text) {
				return recordcodec.ErrLimitExceeded
			}
		}
	}
	return nil
}

func validateLimits(c Config) error {
	if err := c.ValidateStrings(); err != nil {
		return err
	}
	if c.MaxVectorBytes == 0 || c.MaxDimensions <= 0 || c.MaxVectors <= 0 ||
		c.MaxSegments <= 0 || c.MaxDocuments <= 0 || c.MaxChunksPerDocument <= 0 || c.MaxQueryChunks <= 0 ||
		c.MaxK <= 0 || c.MaxEfSearch <= 0 || c.MaxVisitLimit <= 0 {
		return recordcodec.ErrLimitExceeded
	}
	return nil
}
