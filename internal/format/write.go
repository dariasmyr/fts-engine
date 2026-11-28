package format

import "io"

// WriteAll writes all data or returns the writer error. Writers that report no
// progress or an invalid byte count fail with io.ErrShortWrite.
func WriteAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
