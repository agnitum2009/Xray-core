//go:build !wasm && !openbsd
// +build !wasm,!openbsd

package buf

import (
	"io"
	"sync/atomic"
	"syscall"

	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/features/stats"
)

type allocStrategy struct {
	current  uint32
	lowReads uint8
}

func (s *allocStrategy) Current() uint32 {
	return s.current
}

// Adjust adapts iovec capacity using the number of bytes read in the last batch.
// Reads >= Size grow capacity, medium reads keep it, and only sustained tiny
// reads shrink it. Non-blocking readv returns immediately available bytes and
// never delays small packets to fill iovecs.
func (s *allocStrategy) Adjust(nBytes uint32) {
	if nBytes >= uint32(Size) {
		next := s.current * 2
		need := (nBytes + uint32(Size) - 1) / uint32(Size)
		if need > next {
			next = need
		}
		s.current = next
		s.lowReads = 0
	} else if nBytes >= uint32(Size)/2 {
		if s.current == 0 {
			s.current = 1
		}
		s.lowReads = 0
	} else {
		s.lowReads++
		if s.lowReads >= 3 {
			s.current /= 2
			if s.current < 1 {
				s.current = 1
			}
			s.lowReads = 0
		}
	}

	if s.current > 16 {
		s.current = 16
	}

	if s.current == 0 {
		s.current = 1
	}
}

func (s *allocStrategy) Alloc() []*Buffer {
	bs := make([]*Buffer, s.current)
	for i := range bs {
		bs[i] = newPooledBuffer()
	}
	return bs
}

type multiReader interface {
	// Init prepares the buffers to be used by the next Read.
	Init([]*Buffer)
	// Read returns (-1, nil) when no data is temporarily available, leaving
	// readiness waiting to rawConn.Read. Any other error is returned to the caller.
	Read(fd uintptr) (int32, error)
	Clear()
}

// ReadVReader is a Reader that uses readv(2) syscall to read data.
type ReadVReader struct {
	io.Reader
	rawConn syscall.RawConn
	mr      multiReader
	alloc   allocStrategy
	counter stats.Counter
	read    func(uintptr) bool
	nBytes  int32
	readErr error
}

// NewReadVReader creates a new ReadVReader.
func NewReadVReader(reader io.Reader, rawConn syscall.RawConn, counter stats.Counter) *ReadVReader {
	r := &ReadVReader{
		Reader:  reader,
		rawConn: rawConn,
		alloc: allocStrategy{
			current: 1,
		},
		mr:      newMultiReader(),
		counter: counter,
	}
	r.read = r.readFD
	return r
}

func (r *ReadVReader) readFD(fd uintptr) bool {
	r.nBytes, r.readErr = r.mr.Read(fd)
	return r.nBytes >= 0 || r.readErr != nil
}

func (r *ReadVReader) readMulti() (MultiBuffer, error) {
	bs := r.alloc.Alloc()

	r.mr.Init(bs)
	r.nBytes = 0
	r.readErr = nil
	err := r.rawConn.Read(r.read)
	r.mr.Clear()

	nBytes, readErr := r.nBytes, r.readErr
	if err == nil {
		err = readErr
	}
	if err != nil {
		ReleaseMulti(MultiBuffer(bs))
		return nil, err
	}

	if nBytes == 0 {
		ReleaseMulti(MultiBuffer(bs))
		return nil, io.EOF
	}

	nBuf := 0
	for nBytes > 0 {
		end := nBytes
		if end > Size {
			end = Size
		}
		bs[nBuf].start = 0
		bs[nBuf].end = end
		nBytes -= end
		nBuf++
	}

	for i := nBuf; i < len(bs); i++ {
		bs[i].Release()
		bs[i] = nil
	}

	return MultiBuffer(bs[:nBuf]), nil
}

// ReadMultiBuffer implements Reader.
func (r *ReadVReader) ReadMultiBuffer() (MultiBuffer, error) {
	if r.alloc.Current() == 1 {
		b, err := ReadBuffer(r.Reader)
		if b == nil {
			return nil, err
		}
		if b.Len() > 0 {
			r.alloc.Adjust(uint32(b.Len()))
		}
		if r.counter != nil {
			r.counter.Add(int64(b.Len()))
		}
		return MultiBuffer{b}, err
	}

	mb, err := r.readMulti()
	if r.counter != nil && mb != nil {
		r.counter.Add(int64(mb.Len()))
	}
	if err != nil {
		return nil, err
	}
	r.alloc.Adjust(uint32(mb.Len()))
	return mb, nil
}

var useReadv atomic.Bool

func useReadV() bool {
	return useReadv.Load()
}

func reloadEnvSettings() error {
	const defaultFlagValue = "NOT_DEFINED_AT_ALL"
	value := platform.NewEnvFlag(platform.UseReadV).GetValue(func() string { return defaultFlagValue })
	enabled := false
	switch value {
	case defaultFlagValue, "auto", "enable":
		enabled = true
	}
	useReadv.Store(enabled)
	return nil
}

func init() {
	platform.RegisterEnvReload(reloadEnvSettings)
}
