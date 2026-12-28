package buf

import (
	"errors"
	"io"
	"os"
	"runtime/debug"
	"testing"
)

func TestLabVAAllocStrategyGrowthAndShrink(t *testing.T) {
	s := allocStrategy{current: 1}
	for i, nBytes := range []uint32{8192, 16384, 32768, 65536, 200000} {
		want := []uint32{2, 4, 8, 16, 16}[i]
		s.Adjust(nBytes)
		if got := s.Current(); got != want {
			t.Fatalf("growth after Adjust(%d): got %d, want %d", nBytes, got, want)
		}
	}

	for i := 0; i < 2; i++ {
		s.Adjust(4096)
		if got := s.Current(); got != 16 {
			t.Fatalf("medium batch %d changed capacity: got %d, want 16", i+1, got)
		}
	}

	for round, want := range []uint32{8, 4, 2, 1, 1} {
		for i := 0; i < 2; i++ {
			s.Adjust(64)
			if got := s.Current(); got != []uint32{16, 8, 4, 2, 1}[round] {
				t.Fatalf("small batch %d in round %d shrank early: got %d", i+1, round+1, got)
			}
		}
		s.Adjust(64)
		if got := s.Current(); got != want {
			t.Fatalf("third small batch in round %d: got %d, want %d", round+1, got, want)
		}
	}

	s = allocStrategy{current: 4}
	s.Adjust(64)
	s.Adjust(8192)
	if got := s.Current(); got != 8 {
		t.Fatalf("growth after an isolated small batch: got %d, want 8", got)
	}
	if s.lowReads != 0 {
		t.Fatalf("large batch did not clear lowReads: got %d", s.lowReads)
	}

	s.current = 4
	for i := 0; i < 2; i++ {
		s.Adjust(64)
		if got := s.Current(); got != 4 {
			t.Fatalf("small batch %d shrank early: got %d, want 4", i+1, got)
		}
	}
	s.Adjust(64)
	if got := s.Current(); got != 2 {
		t.Fatalf("third consecutive small batch: got %d, want 2", got)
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

type labVANoCallRawConn struct{}

func (c *labVANoCallRawConn) Control(f func(uintptr)) error {
	return nil
}

func (c *labVANoCallRawConn) Read(f func(uintptr) bool) error {
	return nil
}

func (c *labVANoCallRawConn) Write(f func(uintptr) bool) error {
	return nil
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

func TestLabVAReadMultiAllocLow(t *testing.T) {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "-race" && setting.Value == "true" {
				t.Skip("allocation count is not stable under the race detector")
			}
		}
	}

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	rawConn, err := pr.SyscallConn()
	if err != nil {
		pw.Close()
		t.Fatal(err)
	}
	r := NewReadVReader(pr, rawConn, nil)
	r.alloc.current = 4
	data := make([]byte, 4*Size)

	requests := make(chan []byte)
	results := make(chan error)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for pending := range requests {
			var writeErr error
			for len(pending) > 0 {
				var n int
				n, writeErr = pw.Write(pending)
				if writeErr != nil {
					break
				}
				pending = pending[n:]
			}
			results <- writeErr
		}
	}()
	defer func() {
		close(requests)
		<-stopped
		pw.Close()
	}()

	writeData := func() error {
		requests <- data
		return <-results
	}
	if err := writeData(); err != nil {
		t.Fatal(err)
	}
	mb, err := r.readMulti()
	if err != nil {
		t.Fatal(err)
	}
	ReleaseMulti(mb)

	allocs := testing.AllocsPerRun(200, func() {
		if err := writeData(); err != nil {
			t.Fatalf("pipe write: %v", err)
		}
		mb, err := r.readMulti()
		if err != nil {
			t.Fatalf("readMulti: %v", err)
		}
		ReleaseMulti(mb)
	})
	if allocs > 1.2 {
		t.Fatalf("readMulti allocations = %f, want <= 1.2", allocs)
	}
}

func TestLabVAReadMultiNoCallbackNoStale(t *testing.T) {
	r := NewReadVReader(nil, &labVANoCallRawConn{}, nil)
	r.alloc.current = 2
	r.nBytes = 8192

	mb, err := r.readMulti()
	if err != io.EOF {
		t.Fatalf("readMulti error = %v, want io.EOF", err)
	}
	if mb != nil {
		t.Fatalf("readMulti returned stale data: %v", mb)
	}
}
