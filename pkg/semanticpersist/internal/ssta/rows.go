package ssta

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

func encodeRef(e *recordcodec.Encoder, ref index.Ref, maxString int) {
	e.WriteString(string(ref.ID), maxString)
	e.WriteString(string(ref.DocID), maxString)
	e.WriteString(ref.Field, maxString)
	e.WriteUint32(ref.Ordinal)
	e.WriteUint64(ref.StartByte)
	e.WriteUint64(ref.EndByte)
}

func decodeRef(d *recordcodec.Decoder) index.Ref {
	return index.Ref{ID: index.ChunkID(d.ReadString()), DocID: fts.DocID(d.ReadString()), Field: d.ReadString(), Ordinal: d.ReadUint32(), StartByte: d.ReadUint64(), EndByte: d.ReadUint64()}
}
