package proxy

import (
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

func labVFDUpstreamRef(mb buf.MultiBuffer, skip int32, typ byte) (end int32, remaining int32, lastType byte) {
	b := make([]byte, mb.Len())
	mb.Copy(b)
	i := int(skip)
	handshake := skip > 0 && typ == 0x16
	if skip > 0 && typ == 0x17 && i <= len(b) {
		end = skip
	}
	for i+5 <= len(b) {
		typ = b[i]
		if typ < 0x14 || typ > 0x17 || b[i+1] != 0x03 {
			return 0, -1, 0
		}
		handshake = handshake || typ == 0x16
		next := i + 5 + (int(b[i+3])<<8 | int(b[i+4]))
		if typ == 0x17 && next <= len(b) {
			end = int32(next)
		}
		i = next
	}
	if handshake {
		end = 0
	}
	if i < len(b) {
		return end, -1, 0
	}
	return end, int32(i - len(b)), typ
}

type labVFDRng struct{ s uint64 }

func (r *labVFDRng) next() uint64 {
	r.s ^= r.s << 13
	r.s ^= r.s >> 7
	r.s ^= r.s << 17
	return r.s
}

func (r *labVFDRng) n(m int) int {
	if m <= 1 {
		return 0
	}
	return int(r.next() % uint64(m))
}

func labVFDMB(r *labVFDRng, p []byte) buf.MultiBuffer {
	if len(p) == 0 {
		return buf.MultiBuffer{}
	}
	var mb buf.MultiBuffer
	for len(p) > 0 {
		k := 1 + r.n(400)
		if k > len(p) {
			k = len(p)
		}
		b := buf.New()
		b.Write(p[:k])
		mb = append(mb, b)
		p = p[k:]
	}
	return mb
}

func labVFDReleaseMB(mb buf.MultiBuffer) {
	for _, b := range mb {
		if b != nil {
			b.Release()
		}
	}
}

func TestLabVFDZeroCopyDifferential(t *testing.T) {
	r := &labVFDRng{s: 0x9e3779b97f4a7c15}
	lens := []int{0, 1, 5, 53, 100, 1000, 16401}
	for sample := 0; sample < 8000; sample++ {
		var data []byte
		target := 2500 + r.n(6000)
		for len(data) < target {
			switch r.n(4) {
			case 0, 1:
				recLen := lens[r.n(len(lens))]
				hdr := []byte{0x14 + byte(r.n(4)), 0x03, 0x03, byte(recLen >> 8), byte(recLen)}
				data = append(data, hdr...)
				body := make([]byte, recLen)
				for i := range body {
					body[i] = byte(r.next())
				}
				data = append(data, body...)
			case 2:
				data = append(data, 0x17, 0x02, byte(r.n(255)), byte(r.n(255)), byte(r.n(255)), byte(r.n(255)))
				if n := r.n(50); n > 0 {
					for i := 0; i < n; i++ {
						data = append(data, byte(r.next()))
					}
				}
			default:
				if n := r.n(80); n > 0 {
					for i := 0; i < n; i++ {
						data = append(data, byte(r.next()))
					}
				}
			}
		}
		if len(data) > 0 {
			data = data[:1+r.n(len(data))]
		}
		// Stream chunks one at a time and release immediately so pool buffers are reused.
		var rem int32
		var typ byte
		pos := 0
		madeAny := false
		for pos < len(data) {
			k := 1 + r.n(4000)
			if pos+k > len(data) {
				k = len(data) - pos
			}
			mb := labVFDMB(r, data[pos:pos+k])
			pos += k
			madeAny = true

			skip := max(rem, 0)
			rEnd, rRem, rTyp := labVFDUpstreamRef(mb, skip, typ)
			gEnd, gRem, gTyp := tlsRecordEnd(mb, skip, typ)
			labVFDReleaseMB(mb)
			if rEnd != gEnd || rRem != gRem || rTyp != gTyp {
				t.Fatalf("sample %d mismatch: skip=%d typ=%#x ref=(%d,%d,%#x) got=(%d,%d,%#x)", sample, skip, typ, rEnd, rRem, rTyp, gEnd, gRem, gTyp)
			}
			rem, typ = rRem, rTyp
		}
		if !madeAny {
			mb := labVFDMB(r, nil)
			rEnd, rRem, rTyp := labVFDUpstreamRef(mb, 0, 0)
			gEnd, gRem, gTyp := tlsRecordEnd(mb, 0, 0)
			if rEnd != gEnd || rRem != gRem || rTyp != gTyp {
				t.Fatalf("empty stream mismatch ref=(%d,%d,%#x) got=(%d,%d,%#x)", rEnd, rRem, rTyp, gEnd, gRem, gTyp)
			}
		}
	}

	base := make([]byte, 0, 32923)
	base = append(base, 0x16, 0x03, 0x03, 0x00, 0x64)
	base = append(base, make([]byte, 100)...)
	base = append(base, 0x17, 0x03, 0x03, 0x40, 0x11)
	base = append(base, make([]byte, 16401)...)
	base = append(base, 0x17, 0x03, 0x03, 0x40, 0x11)
	base = append(base, make([]byte, 16401)...)
	base = append(base, 0x17, 0x03)

	cuts := []int{0, 1, 3, 4, 5, 6, 105, 106, 107, 16511, 16512, 33017, 33020}
	types := []byte{0, 0x14, 0x16, 0x17, 0xff}
	for _, cut := range cuts {
		c := cut
		if c > len(base) {
			c = len(base)
		}
		mb := labVFDMB(r, base[:c])
		skips := []int32{0, 1, 5, 50, 105, 100, int32(c), int32(c + 7)}
		for _, skip := range skips {
			for _, ty := range types {
				rEnd, rRem, rTyp := labVFDUpstreamRef(mb, skip, ty)
				gEnd, gRem, gTyp := tlsRecordEnd(mb, skip, ty)
				if rEnd != gEnd || rRem != gRem || rTyp != gTyp {
					t.Fatalf("boundary cut=%d skip=%d typ=%#x ref=(%d,%d,%#x) got=(%d,%d,%#x)", c, skip, ty, rEnd, rRem, rTyp, gEnd, gRem, gTyp)
				}
			}
		}
		labVFDReleaseMB(mb)
		if c == 0 {
			em := buf.MultiBuffer{}
			rEnd, rRem, rTyp := labVFDUpstreamRef(em, 0, 0)
			gEnd, gRem, gTyp := tlsRecordEnd(em, 0, 0)
			if rEnd != gEnd || rRem != gRem || rTyp != gTyp {
				t.Fatalf("empty mismatch ref=(%d,%d,%#x) got=(%d,%d,%#x)", rEnd, rRem, rTyp, gEnd, gRem, gTyp)
			}
		}
	}
}

func TestLabVFDAllocZero(t *testing.T) {
	if labPaddingRaceBuild() {
		t.Skip("race")
	}
	r := &labVFDRng{s: 0x243f6a8885a308d3}
	var data []byte
	for range 2 {
		data = append(data, 0x17, 0x03, 0x03, 0x00, 0x64)
		data = append(data, make([]byte, 100)...)
	}
	data = append(data, 0x17, 0x03, 0x03, 0x00, 0x64)
	data = append(data, make([]byte, 45)...)
	mb := labVFDMB(r, data)
	defer labVFDReleaseMB(mb)
	rEnd, rRem, rTyp := labVFDUpstreamRef(mb, 0, 0)
	gEnd, gRem, gTyp := tlsRecordEnd(mb, 0, 0)
	if rEnd != gEnd || rRem != gRem || rTyp != gTyp {
		t.Fatalf("mismatch ref=(%d,%d,%#x) got=(%d,%d,%#x)", rEnd, rRem, rTyp, gEnd, gRem, gTyp)
	}
	allocs := testing.AllocsPerRun(500, func() {
		_, _, _ = tlsRecordEnd(mb, 0, 0)
	})
	if allocs != 0 {
		t.Fatalf("want 0 allocs, got %f", allocs)
	}
}
