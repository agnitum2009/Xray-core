package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type labVINMockReader struct {
	batches []buf.MultiBuffer
	calls   int
	onRead  func(int)
}

func (r *labVINMockReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.calls >= len(r.batches) {
		r.calls++
		return nil, io.EOF
	}
	batch := r.batches[r.calls]
	if r.onRead != nil {
		r.onRead(r.calls)
	}
	r.calls++
	return batch, nil
}

type labVINSentinelReader struct {
	batch    buf.MultiBuffer
	sentinel error
	calls    int
}

func (r *labVINSentinelReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.calls++
	if r.calls == 1 {
		return r.batch, nil
	}
	return nil, r.sentinel
}

type labVINZeroNilReader struct{ calls int }

func (r *labVINZeroNilReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.calls++
	return buf.MultiBuffer{nil}, nil
}

func labVINNewBuffer(data []byte) *buf.Buffer {
	b := buf.New()
	_, _ = b.Write(data)
	return b
}

func labVINBytes(mb buf.MultiBuffer) []byte {
	var out []byte
	for _, b := range mb {
		if b != nil {
			out = append(out, b.Bytes()...)
		}
	}
	return out
}

func labVINReleaseResultAndUnused(out buf.MultiBuffer, batches []buf.MultiBuffer) {
	returned := make(map[*buf.Buffer]struct{}, len(out))
	for _, b := range out {
		if b != nil {
			returned[b] = struct{}{}
		}
	}
	buf.ReleaseMulti(out)
	for _, batch := range batches {
		for _, b := range batch {
			if b != nil {
				if _, ok := returned[b]; !ok {
					b.Release()
				}
			}
		}
	}
}

func TestLabVINCoalesceFromMemoryInput(t *testing.T) {
	initialContent := bytes.Repeat([]byte{0}, 100)
	initial := labVINNewBuffer(initialContent)
	mr := &labVINMockReader{}
	for i := 0; i < 4; i++ {
		content := bytes.Repeat([]byte{byte(i + 1)}, 100)
		mr.batches = append(mr.batches, buf.MultiBuffer{labVINNewBuffer(content)})
	}
	w := &VisionReader{
		Reader:   mr,
		input:    bytes.NewReader(make([]byte, 100)),
		rawInput: bytes.NewBuffer(nil),
	}
	mr.onRead = func(int) {
		tmp := make([]byte, 50)
		_, _ = w.input.Read(tmp)
	}

	out, err := coalesceVisionBufferedRecords(w, buf.MultiBuffer{initial}, nil)
	defer labVINReleaseResultAndUnused(out, mr.batches)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mr.calls != 2 {
		t.Fatalf("reader calls = %d, want 2", mr.calls)
	}
	if len(out) != 3 {
		t.Fatalf("output buffers = %d, want 3", len(out))
	}
	want := append([]byte(nil), initialContent...)
	want = append(want, bytes.Repeat([]byte{1}, 100)...)
	want = append(want, bytes.Repeat([]byte{2}, 100)...)
	if got := labVINBytes(out); !bytes.Equal(got, want) {
		t.Fatalf("output bytes differ: got %d bytes, want %d", len(got), len(want))
	}
}

func TestLabVINCoalesceRawInputBoundsAndNonBlocking(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "incomplete", raw: append([]byte{0x16, 0x03, 0x03, 0x00, 0x64}, make([]byte, 15)...)},
		{name: "zero length", raw: []byte{0x16, 0x03, 0x03, 0x00, 0x00}},
		{name: "oversized", raw: []byte{0x16, 0x03, 0x03, 0xff, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mr := &labVINMockReader{}
			w := &VisionReader{Reader: mr, input: bytes.NewReader(nil), rawInput: bytes.NewBuffer(tc.raw)}
			initialContent := []byte("initial")
			out, err := coalesceVisionBufferedRecords(w, buf.MultiBuffer{labVINNewBuffer(initialContent)}, nil)
			defer buf.ReleaseMulti(out)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if mr.calls != 0 {
				t.Fatalf("reader calls = %d, want 0", mr.calls)
			}
			if got := labVINBytes(out); !bytes.Equal(got, initialContent) {
				t.Fatalf("output = %q, want %q", got, initialContent)
			}
		})
	}

	t.Run("complete record", func(t *testing.T) {
		payload := bytes.Repeat([]byte{0x5a}, 32)
		raw := append([]byte{0x17, 0x03, 0x03, 0x00, 0x20}, payload...)
		mr := &labVINMockReader{batches: []buf.MultiBuffer{{labVINNewBuffer(payload)}}}
		w := &VisionReader{Reader: mr, input: bytes.NewReader(nil), rawInput: bytes.NewBuffer(raw)}
		mr.onRead = func(int) {
			w.rawInput.Next(37)
		}
		prefix := []byte("pre")
		out, err := coalesceVisionBufferedRecords(w, buf.MultiBuffer{labVINNewBuffer(prefix)}, nil)
		defer labVINReleaseResultAndUnused(out, mr.batches)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if mr.calls != 1 {
			t.Fatalf("reader calls = %d, want 1", mr.calls)
		}
		want := append(append([]byte(nil), prefix...), payload...)
		if got := labVINBytes(out); !bytes.Equal(got, want) {
			t.Fatalf("output bytes differ: got %d bytes, want %d", len(got), len(want))
		}
	})
}

func TestLabVINCoalesceLimitsNilFilteringAndErr(t *testing.T) {
	t.Run("hard iteration limit and nil filtering", func(t *testing.T) {
		mr := &labVINZeroNilReader{}
		w := &VisionReader{Reader: mr, input: bytes.NewReader(make([]byte, 50)), rawInput: bytes.NewBuffer(nil)}
		initialContent := []byte("retained")
		out, err := coalesceVisionBufferedRecords(w, buf.MultiBuffer{labVINNewBuffer(initialContent)}, nil)
		defer buf.ReleaseMulti(out)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if mr.calls != 16 {
			t.Fatalf("reader calls = %d, want 16", mr.calls)
		}
		for i, b := range out {
			if b == nil {
				t.Fatalf("output buffer %d is nil", i)
			}
		}
		if got := labVINBytes(out); !bytes.Equal(got, initialContent) {
			t.Fatalf("output = %q, want %q", got, initialContent)
		}
	})
	t.Run("immediate EOF stops loop", func(t *testing.T) {
		mr := &labVINMockReader{}
		w := &VisionReader{Reader: mr, input: bytes.NewReader(make([]byte, 50)), rawInput: bytes.NewBuffer(nil)}
		initialContent := []byte("retained")
		out, err := coalesceVisionBufferedRecords(w, buf.MultiBuffer{labVINNewBuffer(initialContent)}, nil)
		defer buf.ReleaseMulti(out)
		if err != io.EOF {
			t.Fatalf("error = %v, want io.EOF", err)
		}
		if mr.calls != 1 {
			t.Fatalf("reader calls = %d, want 1", mr.calls)
		}
	})

	for _, preserveInputError := range []bool{false, true} {
		name := "propagate sentinel"
		if preserveInputError {
			name = "preserve input error"
		}
		t.Run(name, func(t *testing.T) {
			sentinel := errors.New("sentinel")
			content := []byte("small")
			sr := &labVINSentinelReader{batch: buf.MultiBuffer{labVINNewBuffer(content)}, sentinel: sentinel}
			w := &VisionReader{Reader: sr, input: bytes.NewReader(make([]byte, 50)), rawInput: bytes.NewBuffer(nil)}
			prefix := []byte("prefix")
			var inputErr error
			if preserveInputError {
				inputErr = errors.New("input error")
			}
			out, err := coalesceVisionBufferedRecords(w, buf.MultiBuffer{labVINNewBuffer(prefix)}, inputErr)
			defer labVINReleaseResultAndUnused(out, []buf.MultiBuffer{sr.batch})
			if preserveInputError {
				if err != inputErr {
					t.Fatalf("error = %v, want original %v", err, inputErr)
				}
			} else if err != sentinel {
				t.Fatalf("error = %v, want sentinel", err)
			}
			want := append(append([]byte(nil), prefix...), content...)
			if got := labVINBytes(out); !bytes.Equal(got, want) {
				t.Fatalf("output = %q, want %q", got, want)
			}
		})
	}
}

func TestLabVINVisionReaderPaddingEmptyBlocksNoLeak(t *testing.T) {
	before := buf.New()
	_, _ = before.Write([]byte("before"))
	before.Release()

	uuid := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	state := NewTrafficState(uuid)
	state.Inbound.RemainingCommand = -1
	state.Inbound.RemainingContent = -1
	state.Inbound.RemainingPadding = -1
	state.Inbound.WithinPaddingBuffers = true
	state.NumberOfPacketToFilter = 0
	testseed := []uint32{10, 10, 0, 50}
	userUUID := append([]byte(nil), uuid...)
	first := XtlsPadding(nil, CommandPaddingContinue, &userUUID, false, context.Background(), testseed)
	content := bytes.Repeat([]byte{0x6c}, 40)
	second := XtlsPadding(labVINNewBuffer(content), CommandPaddingContinue, nil, false, context.Background(), testseed)
	third := XtlsPadding(nil, CommandPaddingContinue, nil, false, context.Background(), testseed)
	mr := &labVINMockReader{batches: []buf.MultiBuffer{{first, second, third}}}
	vr := &VisionReader{
		Reader:       mr,
		trafficState: state,
		isUplink:     true,
		input:        bytes.NewReader(nil),
		rawInput:     bytes.NewBuffer(nil),
	}

	mb, err := vr.ReadMultiBuffer()
	after := buf.New()
	after.Release()
	if err != nil {
		buf.ReleaseMulti(mb)
		t.Fatalf("unexpected error: %v", err)
	}
	defer buf.ReleaseMulti(mb)
	if got := labVINBytes(mb); !bytes.Equal(got, content) {
		t.Fatalf("output bytes differ: got %d bytes, want %d", len(got), len(content))
	}
}
