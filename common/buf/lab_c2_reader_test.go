package buf_test

import (
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type labScriptedReader struct {
	chunks      [][]byte
	calls       int
	shortBuffer bool
}

func (r *labScriptedReader) Read(p []byte) (int, error) {
	r.calls++
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	chunk := r.chunks[0]
	r.chunks = r.chunks[1:]
	if len(p) < len(chunk) {
		r.shortBuffer = true
	}
	return copy(p, chunk), nil
}

func labReleaseMultiBuffer(mb buf.MultiBuffer) {
	for _, b := range mb {
		if b != nil {
			b.Release()
		}
	}
}

func TestLabSingleReadLargeRecord(t *testing.T) {
	source := &labScriptedReader{chunks: [][]byte{make([]byte, 16000)}}
	reader := &buf.SingleReader{Reader: source}
	mb, err := reader.ReadMultiBuffer()
	if err != nil {
		t.Fatalf("ReadMultiBuffer returned error: %v", err)
	}
	defer labReleaseMultiBuffer(mb)
	if source.shortBuffer {
		t.Fatal("ReadMultiBuffer supplied a buffer smaller than 16000 bytes")
	}
	if mb.IsEmpty() {
		t.Fatal("ReadMultiBuffer returned an empty MultiBuffer")
	}
	if len(mb) != 1 {
		t.Fatalf("got %d buffers, want 1", len(mb))
	}
	if got := mb.Len(); got != 16000 {
		t.Fatalf("got %d bytes, want 16000", got)
	}
}

func TestLabSingleReadDoesNotWaitForSecondRecord(t *testing.T) {
	source := &labScriptedReader{chunks: [][]byte{
		make([]byte, 16000),
		[]byte("second-read-marker"),
	}}
	reader := &buf.SingleReader{Reader: source}
	mb, err := reader.ReadMultiBuffer()
	if err != nil {
		t.Fatalf("ReadMultiBuffer returned error: %v", err)
	}
	defer labReleaseMultiBuffer(mb)
	if got := mb.Len(); got != 16000 {
		t.Fatalf("got %d bytes, want 16000", got)
	}
	if source.calls != 1 {
		t.Fatalf("reader was called %d times, want exactly 1", source.calls)
	}
}

func TestLabSingleReadEOF(t *testing.T) {
	source := &labScriptedReader{}
	reader := &buf.SingleReader{Reader: source}
	mb, err := reader.ReadMultiBuffer()
	if err != io.EOF {
		t.Fatalf("got error %v, want io.EOF", err)
	}
	defer labReleaseMultiBuffer(mb)
	if !mb.IsEmpty() {
		t.Fatal("EOF result is not empty")
	}
	if len(mb) != 1 || mb[0] != nil {
		t.Fatalf("EOF result shape changed: %#v", mb)
	}
}
