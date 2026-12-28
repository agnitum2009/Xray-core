package proxy

import (
	"bytes"
	"context"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type labCRand struct {
	s uint64
}

func (r *labCRand) next() uint64 {
	r.s ^= r.s << 13
	r.s ^= r.s >> 7
	r.s ^= r.s << 17
	return r.s
}

func (r *labCRand) intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.next() % uint64(n))
}

func labCRefReshapeIndex(data []byte) int {
	index := bytes.LastIndex(data, []byte{0x17, 0x03, 0x03})
	if index < 21 || index > buf.Size-21 {
		return buf.Size / 2
	}
	return index
}

func labCRelease(mb buf.MultiBuffer) {
	for _, b := range mb {
		if b != nil {
			b.Release()
		}
	}
}

func labCMakeMulti(stream []byte, r *labCRand) buf.MultiBuffer {
	mb := make(buf.MultiBuffer, 0, 8)
	pos := 0
	for pos < len(stream) {
		if r.intn(6) == 0 {
			mb = append(mb, buf.New())
		}
		rem := len(stream) - pos
		n := 1 + r.intn(4000)
		if r.intn(5) == 0 {
			n = 1 + r.intn(7)
		}
		if n > rem {
			n = rem
		}
		b := buf.New()
		b.Write(stream[pos : pos+n])
		mb = append(mb, b)
		pos += n
	}
	if len(mb) == 0 || r.intn(3) == 0 {
		mb = append(mb, buf.New())
	}
	return mb
}

func labCGenStream(r *labCRand) []byte {
	mode := r.intn(7)
	var out []byte
	switch mode {
	case 0, 1:
		records := 1 + r.intn(4)
		for k := 0; k < records; k++ {
			l := r.intn(400)
			if r.intn(10) == 0 {
				l = []int{0, 16383, 16384, 2000}[r.intn(4)]
			}
			out = append(out, 0x17, 0x03, 0x03, byte(l>>8), byte(l))
			for j := 0; j < l; j++ {
				out = append(out, byte(r.intn(256)))
			}
		}
		if r.intn(3) == 0 && len(out) > 0 {
			out = out[:r.intn(len(out)+1)]
		}
	case 2:
		n := r.intn(9000)
		for j := 0; j < n; j++ {
			out = append(out, byte(r.intn(256)))
		}
	case 3:
		out = append(out, 0x17, 0x03, 0x03, 0, 0)
		for j := 0; j < r.intn(5); j++ {
			out = append(out, byte(r.intn(256)))
		}
	case 4:
		l := 0xffff
		out = append(out, 0x17, 0x03, 0x03, 0xff, 0xff)
		if r.intn(2) == 0 {
			for j := 0; j < l; j++ {
				out = append(out, byte(r.intn(256)))
			}
		} else {
			for j := 0; j < l-100; j++ {
				out = append(out, byte(r.intn(256)))
			}
		}
	case 5:
		out = append(out, byte(r.intn(256)), 0x03, 0x03, byte(r.intn(256)), byte(r.intn(256)))
	case 6:
		n := r.intn(8)
		for j := 0; j < n; j++ {
			out = append(out, byte(r.intn(256)))
		}
	}
	return out
}

func TestLabCReshapeMultiBufferDifferential(t *testing.T) {
	ctx := context.Background()
	size := int(buf.Size)
	cases := [][]int{
		{-1}, {0}, {20}, {21}, {22}, {4096}, {size - 22}, {size - 21}, {size - 20}, {size - 3},
		// Two hits where global LastIndex is ABOVE window must fall back to buf.Size/2.
		{5000, size - 8}, {21, size - 21}, {21, size - 20}, {22, size - 3},
		// Hit above window plus hit below 21 (must fall back to buf.Size/2).
		{10, size - 8}, {0, size - 3},
	}
	for _, positions := range cases {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte((i*131 + 7) & 0xff)
		}
		for _, pos := range positions {
			if pos >= 0 && pos+3 <= len(data) {
				data[pos] = 0x17
				data[pos+1] = 0x03
				data[pos+2] = 0x03
			}
		}
		expectedIndex := labCRefReshapeIndex(data)
		b := buf.New()
		b.Write(data)
		out := ReshapeMultiBuffer(ctx, buf.MultiBuffer{b})
		if len(out) != 2 {
			t.Fatalf("positions %v: got %d segments, want 2", positions, len(out))
		}
		if int(out[0].Len()) != expectedIndex || int(out[1].Len()) != len(data)-expectedIndex {
			t.Fatalf("positions %v: lengths got (%d,%d), want (%d,%d)", positions, out[0].Len(), out[1].Len(), expectedIndex, len(data)-expectedIndex)
		}
		if !bytes.Equal(out[0].Bytes(), data[:expectedIndex]) || !bytes.Equal(out[1].Bytes(), data[expectedIndex:]) {
			t.Fatalf("positions %v: segment content mismatch", positions)
		}
		labCRelease(out)
	}

	smallData := []byte("small-buffer-unchanged")
	sb := buf.New()
	sb.Write(smallData)
	sout := ReshapeMultiBuffer(ctx, buf.MultiBuffer{sb})
	if len(sout) != 1 || !bytes.Equal(sout[0].Bytes(), smallData) {
		t.Fatal("small buffer changed")
	}
	labCRelease(sout)
}

func TestLabCReshapeMultiBufferAllocs(t *testing.T) {
	data := make([]byte, int(buf.Size))
	data[100] = 0x17
	data[101] = 0x03
	data[102] = 0x03
	ctx := context.Background()
	allocs := testing.AllocsPerRun(100, func() {
		b := buf.New()
		b.Write(data)
		out := ReshapeMultiBuffer(ctx, buf.MultiBuffer{b})
		labCRelease(out)
	})
	if allocs > 10 {
		t.Fatalf("ReshapeMultiBuffer allocated %v per run, want <= 10", allocs)
	}
}

type labCReader struct {
	mb buf.MultiBuffer
}

func (r *labCReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return r.mb, nil
}

func TestLabCVisionReaderNonDirect(t *testing.T) {
	payload := []byte("labc-vision-normal")
	b := buf.New()
	b.Write(payload)
	vr := &VisionReader{
		Reader:       &labCReader{mb: buf.MultiBuffer{b}},
		trafficState: &TrafficState{},
		ctx:          context.Background(),
		isUplink:     true,
	}
	got, err := vr.ReadMultiBuffer()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 || !bytes.Equal(got[0].Bytes(), payload) {
		t.Fatalf("unexpected output buffers: %d", len(got))
	}
	labCRelease(got)
}
