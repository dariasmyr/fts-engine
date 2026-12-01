package recordcodec

import (
	"bytes"
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
)

func TestEncoderRejectsSizeMismatchBeforeFlushing(t *testing.T) {
	t.Parallel()
	const expectedSize = HeaderSize + Uint64Size + ChecksumSize
	var dst bytes.Buffer
	e := NewEncoder(&dst, "TEST", 1, expectedSize, Limits{MaxFileBytes: expectedSize})
	e.WriteUint32(17)
	ref, err := e.Finish()
	if ref != (format.FileRef{}) || !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Finish = %+v, %v; want zero ref and ErrCorrupt", ref, err)
	}
	e.WriteString("\xff", 1)
	if !errors.Is(e.Err(), ErrCorrupt) || dst.Len() != 0 {
		t.Fatalf("error not preserved or incomplete body flushed: %v, %d bytes", e.Err(), dst.Len())
	}
}
