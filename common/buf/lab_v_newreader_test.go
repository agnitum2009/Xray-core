package buf_test

import (
	"bytes"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type labNBCounter struct {
	mu sync.Mutex
	v  int64
}

func (c *labNBCounter) Value() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.v
}

func (c *labNBCounter) Set(v int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.v = v
	return v
}

func (c *labNBCounter) Add(v int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.v += v
	return c.v
}

type labNBPlainReader struct{}

func (labNBPlainReader) Read(p []byte) (int, error) { return 0, io.EOF }

type labNBPacket struct{}

func (labNBPacket) Read(p []byte) (int, error)               { return 0, io.EOF }
func (labNBPacket) ReadFrom(p []byte) (int, net.Addr, error) { return 0, nil, io.EOF }
func (labNBPacket) WriteTo(p []byte, addr net.Addr) (int, error) {
	return len(p), nil
}
func (labNBPacket) Close() error                       { return nil }
func (labNBPacket) LocalAddr() net.Addr                { return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)} }
func (labNBPacket) SetDeadline(t time.Time) error      { return nil }
func (labNBPacket) SetReadDeadline(t time.Time) error  { return nil }
func (labNBPacket) SetWriteDeadline(t time.Time) error { return nil }

func labNBPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		c, err := ln.Accept()
		ch <- result{c, err}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	r := <-ch
	if r.err != nil {
		client.Close()
		t.Fatal(r.err)
	}
	ct := client.(*net.TCPConn)
	st := r.conn.(*net.TCPConn)
	t.Cleanup(func() { ct.Close(); st.Close() })
	return ct, st
}

func labNBReadN(t *testing.T, r buf.Reader, n int) int {
	t.Helper()
	total := 0
	for {
		mb, err := r.ReadMultiBuffer()
		for _, b := range mb {
			total += int(b.Len())
		}
		buf.ReleaseMulti(mb)
		if err == io.EOF {
			return total
		}
		if err != nil {
			t.Fatalf("ReadMultiBuffer: %v", err)
		}
		if total > n {
			t.Fatalf("read more than expected: %d > %d", total, n)
		}
	}
}

func TestLabNewReaderCounterConnectionType(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("readv Linux check")
	}
	ct, st := labNBPair(t)
	cnt := &labNBCounter{}
	if got := buf.NewReader(&stat.CounterConnection{Connection: ct, ReadCounter: cnt}); func() bool { _, ok := got.(*buf.ReadVReader); return ok }() == false {
		t.Fatalf("expected *buf.ReadVReader, got %T", got)
	}
	if got := buf.NewReader(ct); func() bool { _, ok := got.(*buf.ReadVReader); return ok }() == false {
		t.Fatalf("raw TCP expected *buf.ReadVReader, got %T", got)
	}
	_ = st
}

func TestLabNewReaderCounterExactlyOnce(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("readv Linux check")
	}
	const n = 256 * 1024
	ct, st := labNBPair(t)
	cnt := &labNBCounter{}
	r := buf.NewReader(&stat.CounterConnection{Connection: ct, ReadCounter: cnt})
	if _, ok := r.(*buf.ReadVReader); !ok {
		t.Fatalf("expected ReadVReader, got %T", r)
	}
	go func() {
		data := bytes.Repeat([]byte("x"), n)
		for len(data) > 0 {
			m, err := st.Write(data)
			if err != nil {
				return
			}
			data = data[m:]
		}
		st.CloseWrite()
	}()
	if got := labNBReadN(t, r, n); got != n {
		t.Fatalf("read %d bytes, want %d", got, n)
	}
	if got := cnt.Value(); got != n {
		t.Fatalf("counter = %d, want %d", got, n)
	}
}

func TestLabNewReaderNilCounter(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("readv Linux check")
	}
	const n = 128 * 1024
	ct, st := labNBPair(t)
	r := buf.NewReader(&stat.CounterConnection{Connection: ct})
	if _, ok := r.(*buf.ReadVReader); !ok {
		t.Fatalf("expected ReadVReader, got %T", r)
	}
	go func() {
		data := make([]byte, n)
		_, _ = st.Write(data)
		st.CloseWrite()
	}()
	if got := labNBReadN(t, r, n); got != n {
		t.Fatalf("read %d bytes, want %d", got, n)
	}
}

func TestLabNewReaderFallbacks(t *testing.T) {
	if got := buf.NewReader(labNBPlainReader{}); func() bool { _, ok := got.(*buf.SingleReader); return ok }() == false {
		t.Fatalf("plain reader expected SingleReader, got %T", got)
	}
	br := &buf.BufferedReader{Reader: &buf.SingleReader{Reader: bytes.NewReader([]byte("abc"))}}
	if got := buf.NewReader(br); got != br {
		t.Fatalf("BufferedReader not returned as-is: %T", got)
	}
	if got := buf.NewReader(labNBPacket{}); func() bool { _, ok := got.(*buf.PacketReader); return ok }() == false {
		t.Fatalf("PacketConn expected PacketReader, got %T", got)
	}
}
