package buf_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type labSWCall struct {
	bytes   int
	buffers int
}

type labSWSpy struct {
	mu     sync.Mutex
	calls  []labSWCall
	data   []byte
	failAt int
	err    error
}

func (s *labSWSpy) WriteMultiBuffer(mb buf.MultiBuffer) error {
	s.mu.Lock()
	call := labSWCall{buffers: len(mb)}
	for _, b := range mb {
		if b != nil {
			call.bytes += int(b.Len())
			s.data = append(s.data, b.Bytes()...)
		}
	}
	s.calls = append(s.calls, call)
	failed := s.failAt == len(s.calls)
	err := s.err
	s.mu.Unlock()
	buf.ReleaseMulti(mb)
	if failed {
		return err
	}
	return nil
}

func labSWBuffer(p []byte) *buf.Buffer {
	b := buf.NewWithSize(int32(len(p)))
	_, _ = b.Write(p)
	return b
}

func labSWMultiBuffer(tag byte, sizes ...int) buf.MultiBuffer {
	mb := make(buf.MultiBuffer, 0, len(sizes))
	for _, size := range sizes {
		mb = append(mb, labSWBuffer(bytes.Repeat([]byte{tag}, size)))
	}
	return mb
}

func TestLabStreamWriterMergesSingleCall(t *testing.T) {
	const chunkSize = 3072
	expected := make([]byte, 0, 8*chunkSize)
	mb := make(buf.MultiBuffer, 0, 8)
	for i := 0; i < 8; i++ {
		p := make([]byte, chunkSize)
		for j := range p {
			p[j] = byte(i*31 + j)
		}
		expected = append(expected, p...)
		mb = append(mb, labSWBuffer(p))
	}

	spy := new(labSWSpy)
	if err := buf.NewStreamWriter(spy, 16384).WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}
	if len(spy.calls) > 2 {
		t.Fatalf("inner calls = %d, want at most 2", len(spy.calls))
	}
	for _, call := range spy.calls {
		if call.bytes > 16384 {
			t.Fatalf("inner write size = %d, want at most 16384", call.bytes)
		}
	}
	if !bytes.Equal(spy.data, expected) {
		t.Fatal("merged bytes differ from input")
	}
}

type labSWDirectSpy struct {
	mb buf.MultiBuffer
}

func (s *labSWDirectSpy) WriteMultiBuffer(mb buf.MultiBuffer) error {
	s.mb = mb
	return nil
}

func TestLabStreamWriterDirectAndEmpty(t *testing.T) {
	direct := new(labSWDirectSpy)
	writer := buf.NewStreamWriter(direct, 16384)
	b := labSWBuffer([]byte("direct"))
	if err := writer.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
		t.Fatal(err)
	}
	if len(direct.mb) != 1 || direct.mb[0] != b {
		t.Fatal("single buffer was not passed through unchanged")
	}
	b.Release()

	spy := new(labSWSpy)
	writer = buf.NewStreamWriter(spy, 16384)
	if err := writer.WriteMultiBuffer(nil); err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteMultiBuffer(buf.MultiBuffer{}); err != nil {
		t.Fatal(err)
	}
	if len(spy.calls) != 0 {
		t.Fatal("empty input reached inner writer")
	}
}

func TestLabStreamWriterNoTailRetention(t *testing.T) {
	spy := new(labSWSpy)
	writer := buf.NewStreamWriter(spy, 16384)
	payload := bytes.Repeat([]byte{0x5a}, 1000)
	if err := writer.WriteMultiBuffer(labSWMultiBuffer(0x5a, 400, 600)); err != nil {
		t.Fatal(err)
	}
	if len(spy.calls) != 1 || !bytes.Equal(spy.data, payload) {
		t.Fatal("first call did not immediately write all 1000 bytes")
	}
}

func TestLabStreamWriterSecondWriteError(t *testing.T) {
	sentinel := errors.New("second write failed")
	spy := &labSWSpy{failAt: 2, err: sentinel}
	err := buf.NewStreamWriter(spy, 16384).WriteMultiBuffer(labSWMultiBuffer(0x33, 3072, 3072, 3072, 3072, 3072, 3072, 3072, 3072))
	if !errors.Is(err, sentinel) {
		t.Fatalf("error = %v, want sentinel", err)
	}
	if len(spy.calls) != 2 {
		t.Fatalf("inner calls = %d, want 2", len(spy.calls))
	}
}

type labSWShortWriter struct {
	data []byte
}

func (w *labSWShortWriter) Write(p []byte) (int, error) {
	n := len(p)/3 + 1
	if n > len(p) {
		n = len(p)
	}
	w.data = append(w.data, p[:n]...)
	return n, nil
}

type labSWZeroWriter struct{}

func (labSWZeroWriter) Write([]byte) (int, error) {
	return 0, nil
}

func TestLabStreamWriteMultiBufferShortWrites(t *testing.T) {
	expected := make([]byte, 10000)
	for i := range expected {
		expected[i] = byte(i)
	}
	short := new(labSWShortWriter)
	remaining, err := buf.WriteMultiBuffer(short, buf.MultiBuffer{
		labSWBuffer(expected[:1234]),
		labSWBuffer(expected[1234:]),
	})
	if err != nil || remaining != nil {
		t.Fatalf("remaining = %v, error = %v", remaining, err)
	}
	if !bytes.Equal(short.data, expected) {
		t.Fatal("short writes lost or reordered bytes")
	}

	remaining, err = buf.WriteMultiBuffer(labSWZeroWriter{}, buf.MultiBuffer{labSWBuffer([]byte("blocked"))})
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("zero-write error = %v, want io.ErrShortWrite", err)
	}
	if len(remaining) != 0 {
		t.Fatal("zero-write result retained released buffer")
	}
}

type labSWWriterConn struct {
	net.Conn
	calls int
	data  []byte
}

func (c *labSWWriterConn) WriteMultiBuffer(mb buf.MultiBuffer) error {
	c.calls++
	for _, b := range mb {
		if b != nil {
			c.data = append(c.data, b.Bytes()...)
		}
	}
	buf.ReleaseMulti(mb)
	return nil
}

type labSWCounter struct {
	value int64
}

func (c *labSWCounter) Value() int64 {
	return c.value
}

func (c *labSWCounter) Set(value int64) int64 {
	c.value = value
	return c.value
}

func (c *labSWCounter) Add(value int64) int64 {
	c.value += value
	return c.value
}

func TestLabStreamNewWriterCounterConnection(t *testing.T) {
	inner := new(labSWWriterConn)
	counter := new(labSWCounter)
	writer := buf.NewWriter(&stat.CounterConnection{Connection: inner, WriteCounter: counter})
	if err := writer.WriteMultiBuffer(labSWMultiBuffer(0x71, 1500, 2500)); err != nil {
		t.Fatal(err)
	}
	if inner.calls != 1 {
		t.Fatalf("inner calls = %d, want 1", inner.calls)
	}
	if counter.Value() != 4000 {
		t.Fatalf("counter = %d, want 4000", counter.Value())
	}
	if len(inner.data) != 4000 || !bytes.Equal(inner.data, bytes.Repeat([]byte{0x71}, 4000)) {
		t.Fatal("inner writer received incorrect bytes")
	}
}

type labSWSafeSpy struct {
	mu    sync.Mutex
	total int
	byTag map[byte]int
}

func (s *labSWSafeSpy) WriteMultiBuffer(mb buf.MultiBuffer) error {
	s.mu.Lock()
	for _, b := range mb {
		if b == nil {
			continue
		}
		for _, v := range b.Bytes() {
			s.total++
			s.byTag[v]++
		}
	}
	s.mu.Unlock()
	buf.ReleaseMulti(mb)
	return nil
}

func TestLabStreamWriterConcurrentConservation(t *testing.T) {
	spy := &labSWSafeSpy{byTag: make(map[byte]int)}
	writer := buf.NewStreamWriter(spy, 4096)
	const goroutines = 8
	const rounds = 10
	const perRound = 1500 + 2500 + 3500

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(tag byte) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				if err := writer.WriteMultiBuffer(labSWMultiBuffer(tag, 1500, 2500, 3500)); err != nil {
					errCh <- err
					return
				}
			}
		}(byte(g + 1))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	if spy.total != goroutines*rounds*perRound {
		t.Fatalf("total bytes = %d, want %d", spy.total, goroutines*rounds*perRound)
	}
	for g := 0; g < goroutines; g++ {
		tag := byte(g + 1)
		if spy.byTag[tag] != rounds*perRound {
			t.Fatalf("tag %d bytes = %d, want %d", tag, spy.byTag[tag], rounds*perRound)
		}
	}
}
