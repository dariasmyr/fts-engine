package statecodec

import (
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func encodeRef(e *record.Output, ref index.Ref, maxString int) {
	e.WriteString(string(ref.ID), maxString)
	e.WriteString(string(ref.DocID), maxString)
	e.WriteString(ref.Field, maxString)
	e.WriteUint32(ref.Ordinal)
	e.WriteUint64(ref.StartByte)
	e.WriteUint64(ref.EndByte)
}

func decodeRef(d *record.Input) index.Ref {
	return index.Ref{ID: index.ChunkID(d.ReadString()), DocID: document.ID(d.ReadString()), Field: d.ReadString(), Ordinal: d.ReadUint32(), StartByte: d.ReadUint64(), EndByte: d.ReadUint64()}
}
