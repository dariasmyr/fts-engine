package manifestcodec

import (
	"github.com/tryemys/emys/v2/internal/binio"
	"github.com/tryemys/emys/v2/internal/binio/record"
)

func encodeFileRef(e *record.Output, value binio.FileRef) {
	e.WriteUint64(value.Size)
	e.WriteBytes(value.SHA256[:])
}

func decodeFileRef(d *record.Input) binio.FileRef {
	value := binio.FileRef{Size: d.ReadUint64()}
	d.ReadInto(value.SHA256[:])
	return value
}
