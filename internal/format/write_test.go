package format

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestWriteAllWritesCompleteData(t *testing.T) {
	t.Parallel()

	writer := &limitedWriter{limit: 2}
	if err := WriteAll(writer, []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if got := writer.String(); got != "payload" {
		t.Fatalf("written data = %q, want payload", got)
	}
}

func TestWriteAllHandlesWriterResults(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		writer io.Writer
		want   error
	}{
		{name: "no progress", writer: noProgressWriter{}, want: io.ErrShortWrite},
		{name: "invalid count", writer: invalidCountWriter{}, want: io.ErrShortWrite},
		{name: "writer error", writer: errorWriter{}, want: io.ErrClosedPipe},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if err := WriteAll(test.writer, []byte("payload")); !errors.Is(err, test.want) {
				t.Fatalf("WriteAll() error = %v, want %v", err, test.want)
			}
		})
	}
}

type limitedWriter struct {
	bytes.Buffer
	limit int
}

func (w *limitedWriter) Write(data []byte) (int, error) {
	return w.Buffer.Write(data[:min(len(data), w.limit)])
}

type noProgressWriter struct{}

func (noProgressWriter) Write([]byte) (int, error) { return 0, nil }

type invalidCountWriter struct{}

func (invalidCountWriter) Write(data []byte) (int, error) { return len(data) + 1, nil }

type errorWriter struct{}

func (errorWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
