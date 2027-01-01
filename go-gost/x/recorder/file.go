package recorder

import (
	"context"
	"io"

	"github.com/go-gost/core/recorder"
)

type fileRecorderOptions struct {
	sep string
}

type FileRecorderOption func(opts *fileRecorderOptions)

func SepRecorderOption(sep string) FileRecorderOption {
	return func(opts *fileRecorderOptions) {
		opts.sep = sep
	}
}

type fileRecorder struct {
	out io.WriteCloser
	sep string
}

// FileRecorder records data to file.
func FileRecorder(out io.WriteCloser, opts ...FileRecorderOption) recorder.Recorder {
	var options fileRecorderOptions
	for _, opt := range opts {
		opt(&options)
	}

	return &fileRecorder{
		out: out,
		sep: options.sep,
	}
}

// IsFile reports whether a registry swap must finish local file I/O first.
func IsFile(r recorder.Recorder) bool {
	_, ok := r.(*fileRecorder)
	return ok
}

func (r *fileRecorder) Record(ctx context.Context, b []byte, opts ...recorder.RecordOption) error {
	// Loggers and other recorders can share this writer. Keep the separator
	// in the same write and never alter the caller's backing array.
	if r.sep != "" {
		b = append(b[:len(b):len(b)], r.sep...)
	}
	_, err := r.out.Write(b)
	return err
}

func (r *fileRecorder) Close() error {
	return r.out.Close()
}
