package buf_test

import (
	"bytes"
	"runtime/debug"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

func TestLabNPNewPooledBasicsAndIsolation(t *testing.T) {
	const n = 32
	buffers := make([]*buf.Buffer, n)
	for i := 0; i < n; i++ {
		b := buf.NewPooled()
		if b.Len() != 0 {
			t.Fatalf("buffer %d initial Len = %d, want 0", i, b.Len())
		}
		if b.Cap() != buf.Size {
			t.Fatalf("buffer %d Cap = %d, want %d", i, b.Cap(), buf.Size)
		}
		payload := bytes.Repeat([]byte{byte(i + 1)}, buf.Size)
		written, err := b.Write(payload)
		if err != nil || written != buf.Size {
			t.Fatalf("buffer %d Write = (%d, %v)", i, written, err)
		}
		buffers[i] = b
	}
	for i, b := range buffers {
		want := bytes.Repeat([]byte{byte(i + 1)}, buf.Size)
		if !bytes.Equal(b.Bytes(), want) {
			t.Fatalf("live buffer %d contents affected by another buffer", i)
		}
	}
	for _, b := range buffers {
		b.Release()
		b.Release()
	}

	for i := 0; i < 64; i++ {
		b := buf.NewPooled()
		data := []byte{byte(i), byte(i + 1), byte(i + 2)}
		if _, err := b.Write(data); err != nil {
			t.Fatalf("reuse write error: %v", err)
		}
		if !bytes.Equal(b.Bytes(), data) {
			t.Fatalf("reuse contents mismatch: got %v want %v", b.Bytes(), data)
		}
		b.Release()
	}
}

func TestLabNPNewPooledZeroAllocs(t *testing.T) {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "-race" && setting.Value == "true" {
				t.Skip("skipping allocation check under race detector")
			}
		}
	}
	data := []byte{1, 2, 3, 4}
	allocs := testing.AllocsPerRun(2000, func() {
		b := buf.NewPooled()
		_, _ = b.Write(data)
		b.Release()
	})
	if allocs > 0.05 {
		t.Fatalf("NewPooled/Release allocations per run = %f, want <= 0.05", allocs)
	}
}

func labNPBufferBytes(mb buf.MultiBuffer) []byte {
	var out []byte
	for _, b := range mb {
		out = append(out, b.Bytes()...)
	}
	return out
}

func TestLabNPSplitSizeBoundaries(t *testing.T) {
	orig := make([]byte, 6000)
	for i := range orig {
		orig[i] = byte((i*37 + i/7) % 251)
	}
	sizes := []int32{0, 1, 999, 1000, 1001, 1999, 2000, 2001, 2999, 3000, 3001, 5999}
	for _, size := range sizes {
		mb := make(buf.MultiBuffer, 0, 3)
		for start := 0; start < len(orig); {
			length := 1000
			if len(orig)-start < length {
				length = len(orig) - start
			}
			b := buf.New()
			if _, err := b.Write(orig[start : start+length]); err != nil {
				buf.ReleaseMulti(mb)
				b.Release()
				t.Fatalf("input Write failed: %v", err)
			}
			mb = append(mb, b)
			start += length
		}

		tail, head := buf.SplitSize(mb, size)
		headBytes := labNPBufferBytes(head)
		tailBytes := labNPBufferBytes(tail)
		buf.ReleaseMulti(tail)
		buf.ReleaseMulti(head)

		if !bytes.Equal(headBytes, orig[:size]) {
			t.Fatalf("size %d head mismatch: len=%d want %d", size, len(headBytes), size)
		}
		if !bytes.Equal(tailBytes, orig[size:]) {
			t.Fatalf("size %d tail mismatch: len=%d want %d", size, len(tailBytes), len(orig)-int(size))
		}
		combined := append(append([]byte(nil), headBytes...), tailBytes...)
		if !bytes.Equal(combined, orig) {
			t.Fatalf("size %d combined bytes mismatch", size)
		}
	}
}

func TestLabNPSplitSizePoolReuseNoRace(t *testing.T) {
	results := make(chan bool, 8)
	for g := 0; g < 8; g++ {
		go func(worker int) {
			for i := 0; i < 500; i++ {
				if (i+worker)%2 == 0 {
					b := buf.NewPooled()
					payload := bytes.Repeat([]byte{byte(worker + 1)}, 128)
					if _, err := b.Write(payload); err != nil || !bytes.Equal(b.Bytes(), payload) {
						b.Release()
						results <- false
						return
					}
					b.Release()
					continue
				}

				orig := bytes.Repeat([]byte{byte(worker + 7)}, 4096)
				mb := buf.MultiBuffer{buf.New(), buf.New()}
				_, err1 := mb[0].Write(orig[:1000])
				_, err2 := mb[1].Write(orig[1000:])
				if err1 != nil || err2 != nil {
					buf.ReleaseMulti(mb)
					results <- false
					return
				}
				size := int32(1 + (i*37)%4095)
				tail, head := buf.SplitSize(mb, size)
				headBytes := labNPBufferBytes(head)
				tailBytes := labNPBufferBytes(tail)
				buf.ReleaseMulti(tail)
				buf.ReleaseMulti(head)
				combined := append(append([]byte(nil), headBytes...), tailBytes...)
				if !bytes.Equal(headBytes, orig[:size]) || !bytes.Equal(tailBytes, orig[size:]) || !bytes.Equal(combined, orig) {
					results <- false
					return
				}
			}
			results <- true
		}(g)
	}

	for i := 0; i < 8; i++ {
		select {
		case ok := <-results:
			if !ok {
				t.Fatalf("worker %d reported failure", i)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for workers (%d/8 completed)", i)
		}
	}
}
