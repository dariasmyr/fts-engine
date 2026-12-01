package persistfs

import (
	"bufio"
	"fmt"
	"io"
	"os"
)

type TempFileOptions struct {
	Sync           bool
	BufferSize     int
	FlushThreshold int
}

// WriteTempFile writes and closes a temporary file in dir. The caller owns the
// returned path and must either rename or remove it.
func WriteTempFile(dir, pattern string, options TempFileOptions, write func(io.Writer) error) (string, error) {
	if write == nil {
		return "", fmt.Errorf("persistfs: nil writer callback")
	}
	file, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", fmt.Errorf("persistfs: create temp file: %w", err)
	}
	path := file.Name()
	owned := true
	defer func() {
		if owned {
			_ = os.Remove(path)
		}
	}()
	if step, err := writeAndClose(file, options, write); err != nil {
		return "", fmt.Errorf("persistfs: %s temp file: %w", step, err)
	}
	owned = false
	return path, nil
}

// writeAndClose shares the descriptor lifecycle; each caller retains its own
// path ownership and error context.
func writeAndClose(file *os.File, options TempFileOptions, write func(io.Writer) error) (step string, err error) {
	defer func() {
		closeErr := file.Close()
		if err == nil && closeErr != nil {
			step, err = "close", closeErr
		}
	}()
	var writer io.Writer = file
	var buffered *thresholdBufferedWriter
	if options.BufferSize > 0 {
		buffered = newThresholdBufferedWriter(file, options.BufferSize, options.FlushThreshold)
		writer = buffered
	}
	if err := write(writer); err != nil {
		return "write", err
	}
	if buffered != nil {
		if err := buffered.Flush(); err != nil {
			return "flush", err
		}
	}
	if options.Sync {
		if err := SyncFile(file); err != nil {
			return "sync", err
		}
	}
	return "", nil
}

func Replace(source, destination string) error {
	return os.Rename(source, destination)
}

type thresholdBufferedWriter struct {
	writer         *bufio.Writer
	flushThreshold int
	pending        int
}

func newThresholdBufferedWriter(writer io.Writer, bufferSize, flushThreshold int) *thresholdBufferedWriter {
	return &thresholdBufferedWriter{
		writer:         bufio.NewWriterSize(writer, bufferSize),
		flushThreshold: flushThreshold,
	}
}

func (w *thresholdBufferedWriter) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	w.pending += n
	if err != nil {
		return n, err
	}
	if w.flushThreshold > 0 && w.pending >= w.flushThreshold {
		if err := w.writer.Flush(); err != nil {
			return n, err
		}
		w.pending = 0
	}
	return n, nil
}

func (w *thresholdBufferedWriter) Flush() error {
	w.pending = 0
	return w.writer.Flush()
}
