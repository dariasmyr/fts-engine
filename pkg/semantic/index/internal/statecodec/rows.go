package statecodec

import "github.com/dariasmyr/fts-engine/v2/internal/binio/record"

func encodeRow(e *record.Output, ref Row, maxString int) {
	e.WriteUint64(ref.VectorID)
	e.WriteString(ref.ChunkID, maxString)
	e.WriteString(ref.DocID, maxString)
	e.WriteString(ref.Field, maxString)
	e.WriteUint32(ref.Ordinal)
	e.WriteUint64(ref.StartByte)
	e.WriteUint64(ref.EndByte)
}

func decodeRow(d *record.Input) Row {
	return Row{
		VectorID: d.ReadUint64(), ChunkID: d.ReadString(), DocID: d.ReadString(),
		Field: d.ReadString(), Ordinal: d.ReadUint32(), StartByte: d.ReadUint64(), EndByte: d.ReadUint64(),
	}
}
