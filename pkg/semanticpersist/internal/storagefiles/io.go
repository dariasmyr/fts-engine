package storagefiles

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
)

func ReadRegularFile(path string, limit uint64) ([]byte, error) {
	data, err := persistfs.ReadRegularFile(path, limit)
	return data, MapPersistFSError(err, ErrCorrupt)
}

func ReadReferencedFile(path string, ref format.FileRef, limit uint64) ([]byte, error) {
	return readReferencedFileData(path, ref, limit, true)
}

func ReadReferencedFileWithoutHash(path string, ref format.FileRef, limit uint64) ([]byte, error) {
	return readReferencedFileData(path, ref, limit, false)
}

func readReferencedFileData(path string, ref format.FileRef, limit uint64, verifyHash bool) ([]byte, error) {
	file, err := openReferencedFile(path, ref, limit)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, int64(ref.Size)+1))
	if err != nil {
		return nil, err
	}
	if uint64(len(data)) != ref.Size || (verifyHash && sha256.Sum256(data) != ref.SHA256) {
		return nil, ErrCorrupt
	}
	return data, nil
}

func openReferencedFile(path string, ref format.FileRef, limit uint64) (*os.File, error) {
	if ref.Size == 0 || ref.Size > limit || ref.Size >= math.MaxInt64 {
		return nil, ErrLimitExceeded
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, CorruptMissingReference(err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrSymlink
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || uint64(info.Size()) != ref.Size {
		return nil, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, CorruptMissingReference(err)
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() || openedInfo.Size() < 0 || uint64(openedInfo.Size()) != ref.Size {
		_ = file.Close()
		return nil, ErrCorrupt
	}
	return file, nil
}

func VerifyReferencedFile(ctx context.Context, path string, ref format.FileRef, limit uint64) error {
	file, err := openReferencedFile(path, ref, limit)
	if err != nil {
		return err
	}
	hash := sha256.New()
	buffer := make([]byte, 64<<10)
	reader := contextReader{ctx: ctx, reader: io.LimitReader(file, int64(ref.Size)+1)}
	written, copyErr := io.CopyBuffer(hash, reader, buffer)
	if copyErr == nil && (uint64(written) != ref.Size || !equalSHA256(hash.Sum(nil), ref.SHA256)) {
		copyErr = ErrCorrupt
	}
	if copyErr == nil {
		copyErr = file.Sync()
	}
	closeErr := file.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(data []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(data)
}

func CorruptMissingReference(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return ErrCorrupt
	}
	return err
}

func equalSHA256(sum []byte, expected [sha256.Size]byte) bool {
	if len(sum) != sha256.Size {
		return false
	}
	var actual [sha256.Size]byte
	copy(actual[:], sum)
	return actual == expected
}

func WriteDataFile(path string, data []byte) error {
	return persistfs.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		return format.WriteAll(writer, data)
	})
}

func WriteTemporaryData(dir, pattern string, data []byte) (string, error) {
	return persistfs.WriteTempFile(
		dir,
		pattern,
		persistfs.TempFileOptions{Sync: true},
		func(writer io.Writer) error { return format.WriteAll(writer, data) },
	)
}
