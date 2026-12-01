package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"path/filepath"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

const segmentObjectIdentityDomain = "semantic-segment-object-v1"

func ObjectID(vectors, graph generationformat.FileRef) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(segmentObjectIdentityDomain))

	var size [8]byte
	for _, ref := range []generationformat.FileRef{vectors, graph} {
		binary.LittleEndian.PutUint64(size[:], ref.Size)
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(ref.SHA256[:])
	}

	return "seg-" + hex.EncodeToString(hash.Sum(nil))
}

func ValidObjectID(id string) bool {
	const prefix = "seg-"
	const hashHexLength = sha256.Size * 2

	if len(id) != len(prefix)+hashHexLength || !strings.HasPrefix(id, prefix) {
		return false
	}
	if filepath.IsAbs(id) || filepath.VolumeName(id) != "" || strings.ContainsAny(id, `/\\`) {
		return false
	}

	decoded, err := hex.DecodeString(strings.TrimPrefix(id, prefix))
	return err == nil && len(decoded) == sha256.Size && id == strings.ToLower(id)
}

func validSegmentRef(ref generationformat.SegmentRef) bool {
	return ValidObjectID(ref.ObjectID) && ref.ObjectID == ObjectID(ref.Vectors, ref.Graph)
}

func (o *Operation) existingObjectPath(ref generationformat.SegmentRef) (string, error) {
	if !validSegmentRef(ref) {
		return "", ErrCorrupt
	}
	path := o.layout.Segment(ref.ObjectID)
	if err := o.layout.EnsureContained(path); err != nil {
		return "", err
	}
	if err := validateDirectory(path); err != nil {
		return "", CorruptMissingReference(err)
	}
	return path, nil
}
