package mux

import (
	"encoding/binary"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
)

type Writer struct {
	dest         net.Destination
	writer       buf.Writer
	id           uint16
	followup     bool
	hasError     bool
	transferType protocol.TransferType
	globalID     [8]byte
	inbound      *session.Inbound
}

func NewWriter(id uint16, dest net.Destination, writer buf.Writer, transferType protocol.TransferType, globalID [8]byte, inbound *session.Inbound) *Writer {
	return &Writer{
		id:           id,
		dest:         dest,
		writer:       writer,
		followup:     false,
		transferType: transferType,
		globalID:     globalID,
		inbound:      inbound,
	}
}

func NewResponseWriter(id uint16, writer buf.Writer, transferType protocol.TransferType) *Writer {
	return &Writer{
		id:           id,
		writer:       writer,
		followup:     true,
		transferType: transferType,
	}
}

func (w *Writer) getNextFrameMeta() FrameMetadata {
	meta := FrameMetadata{
		SessionID: w.id,
		Target:    w.dest,
		GlobalID:  w.globalID,
		Inbound:   w.inbound,
	}

	if w.followup {
		meta.SessionStatus = SessionStatusKeep
	} else {
		w.followup = true
		meta.SessionStatus = SessionStatusNew
	}

	return meta
}

func (w *Writer) writeMetaOnly() error {
	meta := w.getNextFrameMeta()
	b := buf.New()
	if err := meta.WriteTo(b); err != nil {
		b.Release()
		return err
	}
	return w.writer.WriteMultiBuffer(buf.MultiBuffer{b})
}

// WriteMultiBuffer implements buf.Writer.
func (w *Writer) WriteMultiBuffer(mb buf.MultiBuffer) error {
	out := make(buf.MultiBuffer, 0, 16)
	var outLen int32
	flushOut := func() error {
		if len(out) == 0 {
			return nil
		}
		batch := out
		out = make(buf.MultiBuffer, 0, 16)
		outLen = 0
		if err := w.writer.WriteMultiBuffer(batch); err != nil {
			for j := 0; j < len(mb); j++ {
				if mb[j] != nil {
					mb[j].Release()
					mb[j] = nil
				}
			}
			return err
		}
		return nil
	}

	if mb.IsEmpty() {
		buf.ReleaseMulti(mb)
		return w.writeMetaOnly()
	}

	if w.transferType == protocol.TransferTypeStream {
		var cur *buf.Buffer
		var lenBytes []byte
		var curPayload int32
		closeFrame := func() {
			if cur != nil {
				binary.BigEndian.PutUint16(lenBytes, uint16(curPayload))
				out = append(out, cur)
				outLen += int32(cur.Len())
				cur = nil
				curPayload = 0
			}
		}
		for i := 0; i < len(mb); i++ {
			b := mb[i]
			if b == nil {
				continue
			}
			// Pack full frames across source buffers, never mixing distinct b.UDP values.
			for !b.IsEmpty() {
				if cur != nil && cur.UDP != b.UDP {
					closeFrame()
				}
				if cur == nil {
					meta := w.getNextFrameMeta()
					meta.Option.Set(OptionData)
					cur = buf.New()
					cur.UDP = b.UDP
					if err := meta.WriteTo(cur); err != nil {
						cur.Release()
						cur = nil
						for j := i; j < len(mb); j++ {
							if mb[j] != nil {
								mb[j].Release()
								mb[j] = nil
							}
						}
						buf.ReleaseMulti(out)
						return err
					}
					lenBytes = cur.Extend(2)
				}
				room := int(buf.Size - cur.Len())
				n := int(b.Len())
				if n > room {
					n = room
				}
				_, _ = cur.Write(b.BytesTo(int32(n)))
				b.Advance(int32(n))
				curPayload += int32(n)
				if cur.Len() == buf.Size {
					closeFrame()
					if outLen >= 60*1024 {
						if err := flushOut(); err != nil {
							return err
						}
					}
				}
			}
			b.Release()
			mb[i] = nil
		}
		closeFrame()
		return flushOut()
	}

	for i := 0; i < len(mb); i++ {
		b := mb[i]
		if b == nil {
			continue
		}
		meta := w.getNextFrameMeta()
		meta.Option.Set(OptionData)
		frame := buf.New()
		frame.UDP = b.UDP
		if err := meta.WriteTo(frame); err != nil {
			frame.Release()
			b.Release()
			mb[i] = nil
			for j := i + 1; j < len(mb); j++ {
				if mb[j] != nil {
					mb[j].Release()
					mb[j] = nil
				}
			}
			buf.ReleaseMulti(out)
			return err
		}

		lenBytes := frame.Extend(2)
		dataLen := int(b.Len())
		binary.BigEndian.PutUint16(lenBytes, uint16(dataLen))

		if int32(dataLen) <= int32(buf.Size-frame.Len()) {
			_, _ = frame.Write(b.Bytes())
			b.Release()
			mb[i] = nil
			out = append(out, frame)
		} else {
			out = append(out, frame)
			out = append(out, b)
			mb[i] = nil
		}

		outLen += int32(frame.Len())
		if outLen >= 60*1024 {
			if err := flushOut(); err != nil {
				return err
			}
		}
	}

	return flushOut()
}

// Close implements common.Closable.
func (w *Writer) Close() error {
	meta := FrameMetadata{
		SessionID:     w.id,
		SessionStatus: SessionStatusEnd,
	}
	if w.hasError {
		meta.Option.Set(OptionError)
	}

	frame := buf.New()
	common.Must(meta.WriteTo(frame))

	w.writer.WriteMultiBuffer(buf.MultiBuffer{frame})
	return nil
}
