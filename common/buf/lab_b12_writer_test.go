package buf_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"runtime/debug"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type labB12Counter struct {
	value int64
}

func (c *labB12Counter) Value() int64 { return c.value }
func (c *labB12Counter) Set(v int64) int64 {
	c.value = v
	return v
}
func (c *labB12Counter) Add(v int64) int64 {
	c.value += v
	return c.value
}

type labB12ShortWriter struct {
	buf        bytes.Buffer
	maxPerCall int
}

// Write flushes to the sink in chunks of at most maxPerCall bytes (like a kernel
// socket write loop) while satisfying io.Writer's full-length or non-nil error contract.
func (w *labB12ShortWriter) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n := len(p)
		if n > w.maxPerCall {
			n = w.maxPerCall
		}
		m, err := w.buf.Write(p[:n])
		total += m
		p = p[n:]
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

type labB12FailWriter struct {
	buf       bytes.Buffer
	remaining int
	err       error
}

func (w *labB12FailWriter) Write(p []byte) (int, error) {
	if w.remaining <= 0 {
		return 0, w.err
	}
	n := len(p)
	if n > w.remaining {
		n = w.remaining
	}
	if _, err := w.buf.Write(p[:n]); err != nil {
		return 0, err
	}
	w.remaining -= n
	return n, nil
}

func labB12IsRace() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, setting := range info.Settings {
		if setting.Key == "-race" && setting.Value == "true" {
			return true
		}
	}
	return false
}

func labB12Pattern(size, seed int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte((i*31 + i/7 + seed*17) % 251)
	}
	return b
}

func labB12MBBytes(mb buf.MultiBuffer) []byte {
	var out []byte
	for _, b := range mb {
		if b != nil {
			out = append(out, b.Bytes()...)
		}
	}
	return out
}

func TestLabB12BufferToBytesWriterZeroInternalAllocs(t *testing.T) {
	if labB12IsRace() {
		t.Skip("allocation measurement is not meaningful under -race")
	}
	w := &buf.BufferToBytesWriter{Writer: io.Discard}
	a := buf.FromBytes(labB12Pattern(2048, 1))
	b := buf.FromBytes(labB12Pattern(2048, 2))
	c := buf.FromBytes(labB12Pattern(2048, 3))
	d := buf.FromBytes(labB12Pattern(2048, 4))
	m := make(buf.MultiBuffer, 4)
	m[0], m[1], m[2], m[3] = a, b, c, d
	if err := w.WriteMultiBuffer(m); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(2000, func() {
		m[0], m[1], m[2], m[3] = a, b, c, d
		if err := w.WriteMultiBuffer(m); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 0.05 {
		t.Fatalf("unexpected internal allocations: %.4f", allocs)
	}
}

func TestLabB12BufferToBytesWriterPartialWriteLoop(t *testing.T) {
	p1 := labB12Pattern(1500, 5)
	p2 := labB12Pattern(2500, 6)
	p3 := labB12Pattern(4000, 7)
	expected := append(append(append([]byte(nil), p1...), p2...), p3...)
	sw := &labB12ShortWriter{maxPerCall: 300}
	w := &buf.BufferToBytesWriter{Writer: sw}
	mb := buf.MultiBuffer{buf.FromBytes(p1), buf.FromBytes(p2), buf.FromBytes(p3)}
	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatalf("WriteMultiBuffer failed: %v", err)
	}
	if !bytes.Equal(sw.buf.Bytes(), expected) {
		t.Fatalf("received data mismatch: got %d bytes, want %d", sw.buf.Len(), len(expected))
	}
}

func TestLabB12BufferToBytesWriterErrorAndReuse(t *testing.T) {
	sentinelErr := errors.New("lab b12 sentinel write error")
	fw := &labB12FailWriter{remaining: 2100, err: sentinelErr}
	w := &buf.BufferToBytesWriter{Writer: fw}
	mb := buf.MultiBuffer{
		buf.FromBytes(labB12Pattern(1500, 8)),
		buf.FromBytes(labB12Pattern(1500, 9)),
		buf.FromBytes(labB12Pattern(1500, 10)),
	}
	err := w.WriteMultiBuffer(mb)
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("error = %v, want sentinel error", err)
	}
	if fw.buf.Len() != 2100 {
		t.Fatalf("received %d bytes, want 2100", fw.buf.Len())
	}

	w.Writer = io.Discard
	next := buf.MultiBuffer{buf.FromBytes(labB12Pattern(900, 11)), buf.FromBytes(labB12Pattern(1100, 12))}
	if err := w.WriteMultiBuffer(next); err != nil {
		t.Fatalf("reuse after error failed: %v", err)
	}
}

func TestLabB12BufferToBytesWriterSingleEmptyAndCounter(t *testing.T) {
	var dst bytes.Buffer
	w := &buf.BufferToBytesWriter{Writer: &dst}
	if err := w.WriteMultiBuffer(buf.MultiBuffer(nil)); err != nil {
		t.Fatalf("nil MultiBuffer failed: %v", err)
	}
	if err := w.WriteMultiBuffer(buf.MultiBuffer{}); err != nil {
		t.Fatalf("empty MultiBuffer failed: %v", err)
	}

	p1 := labB12Pattern(700, 13)
	p2 := labB12Pattern(800, 14)
	p3 := labB12Pattern(900, 15)
	p4 := labB12Pattern(1000, 16)
	p5 := labB12Pattern(1100, 17)
	p6 := labB12Pattern(1200, 18)
	expected := make([]byte, 0, len(p1)+len(p2)+len(p3)+len(p4)+len(p5)+len(p6))

	batches := []buf.MultiBuffer{
		{buf.FromBytes(p1), buf.FromBytes(p2), buf.FromBytes(p3)},
		{buf.FromBytes(p4)},
		{buf.FromBytes(p5), buf.FromBytes(p6)},
	}
	for i, batch := range batches {
		expected = append(expected, labB12MBBytes(batch)...)
		if err := w.WriteMultiBuffer(batch); err != nil {
			t.Fatalf("batch %d failed: %v", i, err)
		}
		if !bytes.Equal(dst.Bytes(), expected) {
			t.Fatalf("batch %d output mismatch: got %d bytes, want %d", i, dst.Len(), len(expected))
		}
	}

	// Public wiring counter exact-once over real TCP socket via NewWriter + CounterConnection.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	acceptCh := make(chan net.Conn, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr == nil {
			acceptCh <- c
		} else {
			acceptCh <- nil
		}
	}()
	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	srv := <-acceptCh
	if srv == nil {
		t.Fatal("accept failed")
	}
	defer srv.Close()

	counter := &labB12Counter{}
	tw := buf.NewWriter(&stat.CounterConnection{Connection: cli, WriteCounter: counter})
	if _, ok := tw.(*buf.BufferToBytesWriter); !ok {
		t.Fatalf("expected *buf.BufferToBytesWriter, got %T", tw)
	}
	b1 := buf.New()
	_, _ = b1.Write([]byte("hello-"))
	b2 := buf.New()
	_, _ = b2.Write([]byte("vision"))
	wantPayload := []byte("hello-vision")
	if err := tw.WriteMultiBuffer(buf.MultiBuffer{b1, b2}); err != nil {
		t.Fatal(err)
	}
	// Single-buffer branch on same writer after multi-buffer write
	b3 := buf.New()
	_, _ = b3.Write([]byte("-end"))
	wantPayload = append(wantPayload, []byte("-end")...)
	if err := tw.WriteMultiBuffer(buf.MultiBuffer{b3}); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(wantPayload))
	if _, err := io.ReadFull(srv, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, wantPayload) {
		t.Fatalf("tcp payload mismatch: got %q want %q", got, wantPayload)
	}
	if v := counter.Value(); v != int64(len(wantPayload)) {
		t.Fatalf("WriteCounter = %d, want %d", v, len(wantPayload))
	}
}
