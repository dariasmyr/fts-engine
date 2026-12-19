package index

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/statecodec"
)

// storedState maps SSTA fields to index metadata. Only the header is projected
// up front; the codec reads and fills the actual segment slices one row at a time.
type storedState struct {
	indexMetadata
	Pipeline *PipelineContract
}

func (s *storedState) Header() statecodec.Header {
	c := s.Config
	h := statecodec.Header{
		ID:                   s.ID,
		IndexVersion:         uint64(s.IndexVersion),
		MaxAllocatedVectorID: uint64(s.MaxAllocatedVectorID),
		NextSegmentID:        uint64(s.NextSegmentID),
		SegmentCount:         len(s.Segments),
		Config: statecodec.Config{
			Dimensions:           c.Dimensions,
			MaxLiveVectors:       c.Operational.Capacity.MaxLiveVectors,
			MaxStaleVectors:      c.Operational.Capacity.MaxStaleVectors,
			MaxSegments:          c.Operational.Capacity.MaxSegments,
			MaxChunksPerDocument: c.Operational.Ingestion.MaxChunksPerDocument,
			MaxResults:           c.Operational.Search.MaxResults,
			MaxCandidateChunks:   c.Operational.Search.MaxCandidateChunks,
			MaxChunksPerResult:   c.Operational.Search.MaxChunksPerResult,
			MaxQueryChunks:       c.Operational.Search.MaxQueryChunks,
			MaxNeighbors:         c.Build.MaxNeighbors,
			EfConstruction:       c.Build.EfConstruction,
			EfSearch:             c.Operational.SearchDefaults.EfSearch,
			MaxEfSearch:          c.Operational.Search.MaxEfSearch,
			VisitLimit:           c.Operational.SearchDefaults.VisitLimit,
			MaxVisitLimit:        c.Operational.Search.MaxVisitLimit,
			Seed:                 c.Build.Seed,
		},
	}
	if p := s.Pipeline; p != nil {
		h.Pipeline = &statecodec.Pipeline{
			Dimensions:              p.Model.Dimensions,
			ContextTokens:           p.Model.ContextTokens,
			TargetBytes:             p.Chunking.TargetBytes,
			MaxBytes:                p.Chunking.MaxBytes,
			OverlapBytes:            p.Chunking.OverlapBytes,
			MaxFields:               p.Limits.MaxFields,
			EncodingBehaviorVersion: p.EncodingBehaviorVersion,
			MaxSourceBytes:          p.Limits.MaxSourceBytes,
			MaxEmbeddingBytes:       p.Limits.MaxEmbeddingBytes,
			ID:                      p.Model.ID,
			Revision:                p.Model.Revision,
			DocumentPrefix:          p.Model.DocumentPrefix,
			QueryPrefix:             p.Model.QueryPrefix,
		}
	}
	return h
}

func (s *storedState) Segment(i int) statecodec.Segment {
	seg := s.Segments[i]
	return statecodec.Segment{ID: uint64(seg.ID), RowCount: len(seg.Rows), LivenessWords: seg.LivenessWords}
}

func (s *storedState) Row(i, j int) statecodec.Row {
	row := s.Segments[i].Rows[j]
	r := row.Chunk
	return statecodec.Row{
		VectorID: uint64(row.VectorID), ChunkID: string(r.ID), DocID: string(r.DocID),
		Field: r.Field, Ordinal: r.Ordinal, StartByte: r.StartByte, EndByte: r.EndByte,
	}
}

func (s *storedState) Init(h statecodec.Header) {
	*s = storedState{}
	s.ID = h.ID
	s.IndexVersion = IndexVersion(h.IndexVersion)
	s.MaxAllocatedVectorID = VectorID(h.MaxAllocatedVectorID)
	s.NextSegmentID = SegmentID(h.NextSegmentID)
	s.Segments = make([]segmentMetadata, h.SegmentCount)
	s.Config.Dimensions = h.Config.Dimensions
	s.Config.Operational.Capacity.MaxLiveVectors = h.Config.MaxLiveVectors
	s.Config.Operational.Capacity.MaxStaleVectors = h.Config.MaxStaleVectors
	s.Config.Operational.Capacity.MaxSegments = h.Config.MaxSegments
	s.Config.Operational.Ingestion.MaxChunksPerDocument = h.Config.MaxChunksPerDocument
	s.Config.Operational.Search.MaxResults = h.Config.MaxResults
	s.Config.Operational.Search.MaxCandidateChunks = h.Config.MaxCandidateChunks
	s.Config.Operational.Search.MaxChunksPerResult = h.Config.MaxChunksPerResult
	s.Config.Operational.Search.MaxQueryChunks = h.Config.MaxQueryChunks
	s.Config.Build.MaxNeighbors = h.Config.MaxNeighbors
	s.Config.Build.EfConstruction = h.Config.EfConstruction
	s.Config.Operational.SearchDefaults.EfSearch = h.Config.EfSearch
	s.Config.Operational.Search.MaxEfSearch = h.Config.MaxEfSearch
	s.Config.Operational.SearchDefaults.VisitLimit = h.Config.VisitLimit
	s.Config.Operational.Search.MaxVisitLimit = h.Config.MaxVisitLimit
	s.Config.Build.Seed = h.Config.Seed

	if p := h.Pipeline; p != nil {
		s.Pipeline = &PipelineContract{}
		s.Pipeline.Model.Dimensions = p.Dimensions
		s.Pipeline.Model.ContextTokens = p.ContextTokens
		s.Pipeline.Chunking.TargetBytes = p.TargetBytes
		s.Pipeline.Chunking.MaxBytes = p.MaxBytes
		s.Pipeline.Chunking.OverlapBytes = p.OverlapBytes
		s.Pipeline.Limits.MaxFields = p.MaxFields
		s.Pipeline.EncodingBehaviorVersion = p.EncodingBehaviorVersion
		s.Pipeline.Limits.MaxSourceBytes = p.MaxSourceBytes
		s.Pipeline.Limits.MaxEmbeddingBytes = p.MaxEmbeddingBytes
		s.Pipeline.Model.ID = p.ID
		s.Pipeline.Model.Revision = p.Revision
		s.Pipeline.Model.DocumentPrefix = p.DocumentPrefix
		s.Pipeline.Model.QueryPrefix = p.QueryPrefix
	}
}

func (s *storedState) InitSegment(i int, seg statecodec.Segment) {
	s.Segments[i] = segmentMetadata{ID: SegmentID(seg.ID), Rows: make([]vectorRow, seg.RowCount), LivenessWords: seg.LivenessWords}
}

func (s *storedState) SetRow(i, j int, row statecodec.Row) {
	s.Segments[i].Rows[j] = vectorRow{
		VectorID: VectorID(row.VectorID),
		Chunk: Ref{
			ID: ChunkID(row.ChunkID), DocID: document.ID(row.DocID), Field: row.Field,
			Ordinal: row.Ordinal, StartByte: row.StartByte, EndByte: row.EndByte,
		},
	}
}
