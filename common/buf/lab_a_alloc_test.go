package buf

import (
	"bytes"
	stderrors "errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"testing"
)

type labAQueueReader struct {
	items []MultiBuffer
	idx   int
}

func (r *labAQueueReader) ReadMultiBuffer() (MultiBuffer, error) {
	if r.idx >= len(r.items) {
		return nil, io.EOF
	}
	mb := r.items[r.idx]
	r.idx++
	return mb, nil
}

type labAByteSource struct {
	data []byte
}

func (s *labAByteSource) Read(p []byte) (int, error) {
	n := copy(p, s.data)
	return n, nil
}

type labAMultiSource struct {
	mb    MultiBuffer
	calls int
}

func (s *labAMultiSource) ReadMultiBuffer() (MultiBuffer, error) {
	if s.calls != 0 {
		return nil, io.EOF
	}
	s.calls++
	return s.mb, nil
}

type labANoopWriter struct{}

func (labANoopWriter) WriteMultiBuffer(mb MultiBuffer) error { return nil }

type labAErrorReader struct {
	err error
}

func (r labAErrorReader) ReadMultiBuffer() (MultiBuffer, error) { return nil, r.err }

type labAErrorWriter struct {
	err error
}

func (w labAErrorWriter) WriteMultiBuffer(MultiBuffer) error { return w.err }

type labACounter struct{ value int64 }

func (c *labACounter) Value() int64      { return c.value }
func (c *labACounter) Add(n int64) int64 { prev := c.value; c.value += n; return prev }
func (c *labACounter) Set(v int64) int64 { prev := c.value; c.value = v; return prev }

func labARefRead(r *BufferedReader, b []byte) (int, error) {
	spliter := r.Splitter
	if spliter == nil {
		spliter = SplitBytes
	}
	if !r.Buffer.IsEmpty() {
		buffer, nBytes := spliter(r.Buffer, b)
		r.Buffer = buffer
		if r.Buffer.IsEmpty() {
			r.Buffer = nil
		}
		return nBytes, nil
	}
	mb, err := r.Reader.ReadMultiBuffer()
	if err != nil {
		return 0, err
	}
	mb, nBytes := spliter(mb, b)
	if !mb.IsEmpty() {
		r.Buffer = mb
	}
	return nBytes, nil
}

func labARefReadByte(r *BufferedReader) (byte, error) {
	var b [1]byte
	_, err := labARefRead(r, b[:])
	return b[0], err
}

func labARefReadUint16(r *BufferedReader) (uint16, error) {
	var b [2]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return uint16(b[0])<<8 | uint16(b[1]), nil
}

func labAMakeMB(lengths []int, salt int) MultiBuffer {
	mb := make(MultiBuffer, len(lengths))
	pos := salt
	for i, n := range lengths {
		b := make([]byte, n)
		for j := range b {
			b[j] = byte((pos*37 + j*13 + i*29) & 255)
		}
		mb[i] = FromBytes(b)
		pos += n + i
	}
	return mb
}

func labACloneMB(mb MultiBuffer) MultiBuffer {
	out := make(MultiBuffer, len(mb))
	for i, b := range mb {
		data := append([]byte(nil), b.Bytes()...)
		out[i] = FromBytes(data)
	}
	return out
}

func TestLabAReadByteAllocAndBoundary(t *testing.T) {
	patterns := [][]int{
		{1, 0, 1, 0, 3, 1, 7, 0, 2},
		{0, 1, 1, 1, 1, 0, 1},
		{19, 2, 0, 1, 64, 3, 1, 5},
	}
	for pi, lengths := range patterns {
		initial := labAMakeMB(lengths, pi)
		extra := labAMakeMB([]int{1, 0, 3, 2, 11, 1, 4}, pi+100)
		q1 := &labAQueueReader{items: []MultiBuffer{extra}}
		q2 := &labAQueueReader{items: []MultiBuffer{labACloneMB(extra)}}
		got := &BufferedReader{Reader: q1, Buffer: initial}
		ref := &BufferedReader{Reader: q2, Buffer: labACloneMB(initial)}
		for step := 0; step < 40; step++ {
			gb, ge := got.ReadByte()
			rb, re := labARefReadByte(ref)
			if gb != rb || ge != re {
				t.Fatalf("pattern %d step %d: got (%d,%v), ref (%d,%v)", pi, step, gb, ge, rb, re)
			}
			if got.BufferedBytes() != ref.BufferedBytes() || (got.Buffer == nil) != (ref.Buffer == nil) {
				t.Fatalf("buffer state mismatch at pattern %d step %d", pi, step)
			}
			if step%5 == 4 {
				gp := make([]byte, 5)
				rp := make([]byte, 5)
				gn, gerr := got.Read(gp)
				rn, rerr := ref.Read(rp)
				if gn != rn || gerr != rerr || !bytes.Equal(gp[:gn], rp[:rn]) {
					t.Fatalf("Read mismatch pattern %d step %d", pi, step)
				}
			}
		}
		gd := make([]byte, 512)
		rd := make([]byte, 512)
		gn, ge := io.ReadFull(got, gd)
		rn, re := io.ReadFull(ref, rd)
		if gn != rn || ge != re || !bytes.Equal(gd[:gn], rd[:rn]) {
			t.Fatalf("drain mismatch: (%d,%v) vs (%d,%v)", gn, ge, rn, re)
		}
	}

	// Boundary-crossing semantics are verified against labARefReadByte above; assert the
	// steady hot path (no forced boundary) allocates nothing per byte.
	steady := New()
	steady.Write(make([]byte, 4096))
	br2 := &BufferedReader{Buffer: MultiBuffer{steady}}
	allocs := testing.AllocsPerRun(1000, func() {
		if _, err := br2.ReadByte(); err != nil {
			t.Fatalf("ReadByte error: %v", err)
		}
	})
	steady.Release()
	if allocs != 0 {
		t.Fatalf("ReadByte steady allocations = %v, want 0", allocs)
	}
}

func TestLabAReadUint16SemanticsAndAllocs(t *testing.T) {
	cases := []struct {
		name     string
		lengths  []int
		extra    []int
		splitter func(MultiBuffer, []byte) (MultiBuffer, int)
	}{
		{"large", []int{20, 40}, []int{30}, nil},
		{"cross-boundary", []int{1, 1, 5, 0, 7}, []int{2, 9}, nil},
		{"exact-two", []int{2}, []int{6, 1, 8}, nil},
		{"exact-two-packet", []int{2, 4, 3}, []int{5, 2}, SplitFirstBytes},
		{"packet", []int{1, 5, 3, 9}, []int{2, 8, 1}, SplitFirstBytes},
		{"split-bytes", []int{2, 1, 4}, []int{7, 1}, SplitBytes},
		{"empty", nil, nil, nil},
		{"one-byte-truncated", []int{1}, nil, nil},
	}
	for _, tc := range cases {
		initial := labAMakeMB(tc.lengths, 13)
		extra := labAMakeMB(tc.extra, 77)
		got := &BufferedReader{Reader: &labAQueueReader{items: []MultiBuffer{extra}}, Buffer: initial, Splitter: tc.splitter}
		ref := &BufferedReader{Reader: &labAQueueReader{items: []MultiBuffer{labACloneMB(extra)}}, Buffer: labACloneMB(initial), Splitter: tc.splitter}
		for i := 0; i < 8; i++ {
			gv, ge := got.ReadUint16()
			rv, re := labARefReadUint16(ref)
			if gv != rv || ge != re {
				t.Fatalf("%s read %d: got (%d,%v), ref (%d,%v)", tc.name, i, gv, ge, rv, re)
			}
			if got.BufferedBytes() != ref.BufferedBytes() || (got.Buffer == nil) != (ref.Buffer == nil) {
				t.Fatalf("%s state mismatch at read %d: got buffered %d, ref %d", tc.name, i, got.BufferedBytes(), ref.BufferedBytes())
			}
		}
	}

	for _, splitter := range []func(MultiBuffer, []byte) (MultiBuffer, int){nil, SplitBytes} {
		data := make([]byte, 4*1024*1024)
		for i := range data {
			data[i] = byte(i*17 + 3)
		}
		br := &BufferedReader{Reader: NewReader(bytes.NewReader(data)), Splitter: splitter}
		for i := 0; i < 1000; i++ {
			br.ReadUint16()
		}
		runtime.GC()
		var m0, m1 runtime.MemStats
		runtime.ReadMemStats(&m0)
		const n = 200000
		for i := 0; i < n; i++ {
			if _, err := br.ReadUint16(); err != nil {
				t.Fatalf("unexpected ReadUint16 error: %v", err)
			}
		}
		runtime.ReadMemStats(&m1)
		avg := float64(m1.Mallocs-m0.Mallocs) / n
		if avg > 0.2 {
			t.Fatalf("ReadUint16 splitter=%v allocs/op = %.4f, want <= 0.2 (serial baseline 1.0)", splitter != nil, avg)
		}
	}

	packetMB := labAMakeMB([]int{1, 5, 3}, 31)
	p1 := &BufferedReader{Reader: &labAQueueReader{}, Buffer: packetMB, Splitter: SplitFirstBytes}
	p2 := &BufferedReader{Reader: &labAQueueReader{}, Buffer: labACloneMB(packetMB), Splitter: SplitFirstBytes}
	v1, e1 := p1.ReadUint16()
	v2, e2 := labARefReadUint16(p2)
	if v1 != v2 || e1 != e2 {
		t.Fatalf("packet semantics: (%d,%v) vs (%d,%v)", v1, e1, v2, e2)
	}

	exact := New()
	exact.Write([]byte{0x12, 0x34})
	br := &BufferedReader{Reader: &labAQueueReader{}, Buffer: MultiBuffer{exact}}
	v, err := br.ReadUint16()
	if v != 0x1234 || err != nil || br.Buffer != nil {
		t.Fatalf("exact-two cleanup: v=%x err=%v buffer=%v", v, err, br.Buffer)
	}
}

type labAVerifyWriter struct {
	expected []byte
	off      int
}

func (w *labAVerifyWriter) WriteMultiBuffer(mb MultiBuffer) error {
	for _, b := range mb {
		if b == nil {
			continue
		}
		data := b.Bytes()
		for _, v := range data {
			if w.off >= len(w.expected) || w.expected[w.off] != v {
				w.off = len(w.expected) + 1
				break
			}
			w.off++
		}
		b.Release()
	}
	return nil
}

func TestLabAHeaderPoolConcurrency(t *testing.T) {
	ordinary := New()
	ordinary.WriteByte(1)
	ordinary.Release()
	if ordinary.v != nil || ordinary.start != 0 || ordinary.end != 0 {
		t.Fatal("ordinary buffer not cleared on release")
	}

	ordinary.Release()
	a1 := newPooledBuffer()
	a2 := newPooledBuffer()
	if &a1.v[0] == &a2.v[0] {
		t.Fatal("double release returned duplicate backing array simultaneously")
	}
	a1.Release()
	a2.Release()

	const size = 96 * 1024
	expected := make([]byte, size)
	for i := range expected {
		expected[i] = byte((i*131 + i/8192*29 + i>>11) & 255)
	}
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for round := 0; round < 3; round++ {
				var sr Reader = &SingleReader{Reader: bytes.NewReader(expected)}
				if (g+round)%3 == 0 {
					sr = &PacketReader{Reader: bytes.NewReader(expected)}
				}
				vw := &labAVerifyWriter{expected: expected}
				if err := Copy(sr, vw); err != nil {
					t.Errorf("Copy failed: %v", err)
					return
				}
				if vw.off != len(expected) {
					t.Errorf("data corruption for worker %d round %d: matched %d bytes", g, round, vw.off)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestLabACopyOptionsOrderAndAllocs(t *testing.T) {
	var order []int
	var sc1, sc2 SizeCounter
	counter := &labACounter{}
	options := []CopyOption{CountSize(&sc1), CountSize(&sc2), AddToStatCounter(counter)}
	for i := 0; i < 10; i++ {
		marker := i + 1
		options = append(options, func(h *copyHandler) {
			h.add(copyEntry{kind: copyEntryCustom, data: dataHandler(func(MultiBuffer) { order = append(order, marker) })})
		})
	}
	source := &labAMultiSource{mb: MultiBuffer{FromBytes(bytes.Repeat([]byte{1}, 1000))}}
	if err := Copy(source, labANoopWriter{}, options...); err != nil {
		t.Fatalf("Copy failed: %v", err)
	}
	if sc1.Size != 1000 || sc2.Size != 1000 || counter.value != 1000 {
		t.Fatalf("counter results: %d %d %d", sc1.Size, sc2.Size, counter.value)
	}
	if len(order) != 10 {
		t.Fatalf("custom option count = %d, want 10", len(order))
	}
	for i, v := range order {
		if v != i+1 {
			t.Fatalf("custom option order[%d] = %d", i, v)
		}
	}

	sentinel := stderrors.New("lab-a sentinel")
	if err := Copy(labAErrorReader{err: io.EOF}, labANoopWriter{}); err != nil {
		t.Fatalf("plain EOF returned %v", err)
	}
	if err := Copy(labAErrorReader{err: fmt.Errorf("wrapped: %w", io.EOF)}, labANoopWriter{}); err != nil {
		t.Fatalf("wrapped EOF returned %v", err)
	}
	if err := Copy(labAErrorReader{err: sentinel}, labANoopWriter{}); !IsReadError(err) || IsWriteError(err) {
		t.Fatalf("read error classification failed: %v", err)
	}
	ws := &labAMultiSource{mb: MultiBuffer{FromBytes([]byte{1})}}
	if err := Copy(ws, labAErrorWriter{err: sentinel}); !IsWriteError(err) || IsReadError(err) {
		t.Fatalf("write error classification failed: %v", err)
	}

	reuse := &labAMultiSource{mb: MultiBuffer{FromBytes(bytes.Repeat([]byte{2}, 8192))}}
	var timer labATimer
	optTimer := UpdateActivity(&timer)
	optSize := CountSize(&sc1)
	allocs := testing.AllocsPerRun(1000, func() {
		reuse.calls = 0
		if err := Copy(reuse, labANoopWriter{}, optTimer, optSize); err != nil {
			t.Fatalf("Copy failed: %v", err)
		}
	})
	if allocs > 3 {
		t.Fatalf("Copy allocations = %v, want <= 3", allocs)
	}
}

type labATimer struct{ count int }

func (t *labATimer) Update() { t.count++ }

func TestLabASingleReaderLoop(t *testing.T) {
	source := &labAByteSource{data: make([]byte, Size)}
	sr := &SingleReader{Reader: source}
	for i := 0; i < 2000; i++ {
		mb, err := sr.ReadMultiBuffer()
		if len(mb) != 1 || mb[0] == nil || err != nil {
			t.Fatalf("unexpected SingleReader result: len=%d err=%v", len(mb), err)
		}
		mb[0].Release()
	}
}
