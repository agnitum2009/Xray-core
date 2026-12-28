package buf

import (
	"errors"
	"io"
	"testing"
)

func TestLabVAAllocStrategyGrowthAndShrink(t *testing.T) {
	s := allocStrategy{current: 1}
	for _, want := range []uint32{2, 4, 8, 16, 16} {
		s.Adjust(s.Current())
		if got := s.Current(); got != want {
			t.Fatalf("allocation growth: got %d, want %d", got, want)
		}
	}

	s.Adjust(3)
	if got := s.Current(); got != 3 {
		t.Fatalf("partial-read shrink: got %d, want 3", got)
	}

	s.Adjust(0)
	if got := s.Current(); got != 1 {
		t.Fatalf("zero-read shrink: got %d, want 1", got)
	}
}

type labVARawConn struct {
	err error
}

func (c *labVARawConn) Control(f func(uintptr)) error {
	return c.err
}

func (c *labVARawConn) Read(f func(uintptr) bool) error {
	f(0)
	return c.err
}

func (c *labVARawConn) Write(f func(uintptr) bool) error {
	f(0)
	return c.err
}

type labVAMultiReader struct {
	buffers   []*Buffer
	allocated []*Buffer
	err       error
	cleared   bool
}

func (r *labVAMultiReader) Init(bs []*Buffer) {
	r.buffers = bs
	r.allocated = append(r.allocated[:0], bs...)
}

func (r *labVAMultiReader) Read(fd uintptr) (int32, error) {
	return 0, r.err
}

func (r *labVAMultiReader) Clear() {
	r.cleared = true
}

func TestLabVAReadErrorIsReturnedAndBuffersReleased(t *testing.T) {
	sentinel := errors.New("labVA connection reset")
	mr := &labVAMultiReader{err: sentinel}
	r := NewReadVReader(nil, &labVARawConn{}, nil)
	r.mr = mr
	r.alloc.current = 2

	mb, err := r.ReadMultiBuffer()
	if !errors.Is(err, sentinel) {
		t.Fatalf("ReadMultiBuffer error = %v, want sentinel", err)
	}
	if errors.Is(err, io.EOF) {
		t.Fatal("read error was incorrectly converted to EOF")
	}
	if mb != nil {
		t.Fatalf("ReadMultiBuffer returned non-nil buffer: %v", mb)
	}
	if !mr.cleared {
		t.Fatal("multiReader.Clear was not called")
	}
	if len(mr.allocated) != 2 {
		t.Fatalf("allocated %d buffers, want 2", len(mr.allocated))
	}
	for i, b := range mr.allocated {
		if b.v != nil {
			t.Fatalf("buffer %d was not released", i)
		}
	}
}
