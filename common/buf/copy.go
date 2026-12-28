package buf

import (
	"io"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/features/stats"
)

type dataHandler func(MultiBuffer)

type copyEntryKind uint8

const (
	copyEntryTimer copyEntryKind = iota
	copyEntrySize
	copyEntryStat
	copyEntryCustom
)

type copyEntry struct {
	kind copyEntryKind
	data any
}

type copyHandler struct {
	entries  [2]copyEntry
	count    int
	overflow []copyEntry
}

func (h *copyHandler) add(entry copyEntry) {
	if h.count < len(h.entries) {
		h.entries[h.count] = entry
		h.count++
		return
	}
	h.overflow = append(h.overflow, entry)
}

func (h *copyHandler) handle(b MultiBuffer) {
	for i := 0; i < h.count; i++ {
		h.entries[i].run(b)
	}
	for i := range h.overflow {
		h.overflow[i].run(b)
	}
}

func (e copyEntry) run(b MultiBuffer) {
	switch e.kind {
	case copyEntryTimer:
		e.data.(signal.ActivityUpdater).Update()
	case copyEntrySize:
		e.data.(*SizeCounter).Size += int64(b.Len())
	case copyEntryStat:
		if c, ok := e.data.(stats.Counter); ok && c != nil {
			c.Add(int64(b.Len()))
		}
	case copyEntryCustom:
		e.data.(dataHandler)(b)
	}
}

// SizeCounter is for counting bytes copied by Copy().
type SizeCounter struct {
	Size int64
}

// CopyOption is an option for copying data.
type CopyOption func(*copyHandler)

// UpdateActivity is a CopyOption to update activity on each data copy operation.
func UpdateActivity(timer signal.ActivityUpdater) CopyOption {
	return func(handler *copyHandler) {
		handler.add(copyEntry{kind: copyEntryTimer, data: timer})
	}
}

// CountSize is a CopyOption that sums the total size of data copied into the given SizeCounter.
func CountSize(sc *SizeCounter) CopyOption {
	return func(handler *copyHandler) {
		handler.add(copyEntry{kind: copyEntrySize, data: sc})
	}
}

// AddToStatCounter a CopyOption add to stat counter
func AddToStatCounter(sc stats.Counter) CopyOption {
	return func(handler *copyHandler) {
		handler.add(copyEntry{kind: copyEntryStat, data: sc})
	}
}

type readError struct {
	error
}

func (e readError) Error() string {
	return e.error.Error()
}

func (e readError) Unwrap() error {
	return e.error
}

// IsReadError returns true if the error in Copy() comes from reading.
func IsReadError(err error) bool {
	_, ok := err.(readError)
	return ok
}

type writeError struct {
	error
}

func (e writeError) Error() string {
	return e.error.Error()
}

func (e writeError) Unwrap() error {
	return e.error
}

// IsWriteError returns true if the error in Copy() comes from writing.
func IsWriteError(err error) bool {
	_, ok := err.(writeError)
	return ok
}

func copyInternal(reader Reader, writer Writer, handler *copyHandler) error {
	for {
		buffer, err := reader.ReadMultiBuffer()
		if !buffer.IsEmpty() {
			handler.handle(buffer)
			if werr := writer.WriteMultiBuffer(buffer); werr != nil {
				return writeError{werr}
			}
		}

		if err != nil {
			if errors.Cause(err) == io.EOF {
				return err
			}
			return readError{err}
		}
	}
}

// Copy dumps all payload from reader to writer or stops when an error occurs. It returns nil when EOF.
func Copy(reader Reader, writer Writer, options ...CopyOption) error {
	if len(options) == 0 {
		for {
			buffer, err := reader.ReadMultiBuffer()
			if !buffer.IsEmpty() {
				if werr := writer.WriteMultiBuffer(buffer); werr != nil {
					return writeError{werr}
				}
			}
			if err != nil {
				if errors.Cause(err) == io.EOF {
					return nil
				}
				return readError{err}
			}
		}
	}
	var handler copyHandler
	for _, option := range options {
		option(&handler)
	}
	err := copyInternal(reader, writer, &handler)
	if err != nil && errors.Cause(err) != io.EOF {
		return err
	}
	return nil
}

var ErrNotTimeoutReader = errors.New("not a TimeoutReader")

func CopyOnceTimeout(reader Reader, writer Writer, timeout time.Duration) error {
	timeoutReader, ok := reader.(TimeoutReader)
	if !ok {
		return ErrNotTimeoutReader
	}
	mb, err := timeoutReader.ReadMultiBufferTimeout(timeout)
	if err != nil {
		return err
	}
	return writer.WriteMultiBuffer(mb)
}
