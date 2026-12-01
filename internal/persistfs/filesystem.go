package persistfs

import (
	"fmt"
	"io"
	"math"
	"os"
)

func ValidateDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return ErrSymlink
	}
	if !info.IsDir() {
		return ErrNotDirectory
	}
	return nil
}

func ReadFileLimited(path string, limit int64) ([]byte, error) {
	if limit < 0 || limit == math.MaxInt64 {
		return nil, ErrLimitExceeded
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < 0 || info.Size() > limit {
		return nil, ErrLimitExceeded
	}
	payload, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) > limit {
		return nil, ErrLimitExceeded
	}
	return payload, nil
}

func ReadRegularFile(path string, limit uint64) ([]byte, error) {
	file, err := OpenRegularFile(path, limit, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", path, err)
	}
	if uint64(len(data)) > limit {
		return nil, ErrLimitExceeded
	}
	return data, nil
}

// OpenRegularFile rejects symlinks and checks type and size before and after
// opening. exact == 0 selects only an upper bound; otherwise exact is the
// required size at open. The caller owns the file and must check physical EOF
// when reading to detect changes after Stat.
func OpenRegularFile(path string, limit, exact uint64) (*os.File, error) {
	if exact > limit || exact >= math.MaxInt64 || (exact == 0 && limit >= math.MaxInt64) {
		return nil, ErrLimitExceeded
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrSymlink
	}
	if err := checkRegularSize(info, limit, exact); err != nil {
		return nil, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err = file.Stat()
	if err == nil {
		err = checkRegularSize(info, limit, exact)
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func checkRegularSize(info os.FileInfo, limit, exact uint64) error {
	if !info.Mode().IsRegular() {
		return ErrNotRegular
	}
	if exact != 0 && (info.Size() < 0 || uint64(info.Size()) != exact) {
		return ErrSizeMismatch
	}
	if info.Size() < 0 || uint64(info.Size()) > limit {
		return ErrLimitExceeded
	}
	return nil
}

func SyncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func SyncFile(file *os.File) error {
	if file == nil {
		return os.ErrInvalid
	}
	return file.Sync()
}

func SyncRegularFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return ErrSymlink
	}
	if !info.Mode().IsRegular() {
		return ErrNotRegular
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// WriteExclusiveFile creates path exclusively, streams its contents through
// write, syncs successful output, and closes the file on every path. The caller
// owns cleanup of path when an error is returned.
func WriteExclusiveFile(path string, mode os.FileMode, write func(io.Writer) error) error {
	if write == nil {
		return os.ErrInvalid
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	writeErr := write(file)
	if writeErr == nil {
		writeErr = SyncFile(file)
	}
	closeErr := file.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}
