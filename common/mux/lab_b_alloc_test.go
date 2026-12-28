package mux

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/protocol/dns"
	"github.com/xtls/xray-core/common/session"
)

type labBCaptureWriter struct {
	data bytes.Buffer
}

func (w *labBCaptureWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for _, b := range mb {
		if b != nil {
			w.data.Write(b.Bytes())
			b.Release()
		}
	}
	return nil
}

type labBSliceReader struct {
	raw *bytes.Reader
}

func (r *labBSliceReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	b := buf.New()
	n, err := r.raw.Read(b.Extend(buf.Size))
	b.Resize(0, int32(n))
	if n != 0 {
		return buf.MultiBuffer{b}, nil
	}
	b.Release()
	return nil, err
}

func labBBuffered(raw *bytes.Reader) *buf.BufferedReader {
	return &buf.BufferedReader{Reader: &labBSliceReader{raw: raw}}
}

func TestLabBMuxWriterFrameRoundTrip(t *testing.T) {
	for _, useUDP := range []bool{false, true} {
		var out labBCaptureWriter
		dest := net.TCPDestination(net.DomainAddress("api.example.org"), 443)
		if useUDP {
			dest = net.UDPDestination(net.IPAddress([]byte{8, 8, 8, 8}), 53)
		}
		inbound := &session.Inbound{
			Source: net.TCPDestination(net.IPAddress([]byte{192, 168, 1, 20}), 12345),
			Local:  net.TCPDestination(net.IPAddress([]byte{10, 0, 0, 1}), 443),
		}
		w := NewWriter(77, dest, &out, protocol.TransferTypeStream, [8]byte{1, 2, 3, 4, 5, 6, 7, 8}, inbound)
		if err := w.writeMetaOnly(); err != nil {
			t.Fatal(err)
		}
		payload := buf.New()
		payload.Write([]byte{9, 8, 7, 6})
		if useUDP {
			payload.UDP = &dest
		}
		if err := w.WriteMultiBuffer(buf.MultiBuffer{payload}); err != nil {
			t.Fatal(err)
		}
		w.hasError = true
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		br := labBBuffered(bytes.NewReader(out.data.Bytes()))
		var newFrame FrameMetadata
		if err := newFrame.Unmarshal(br, true); err != nil {
			t.Fatal(err)
		}
		if newFrame.SessionID != 77 || newFrame.SessionStatus != SessionStatusNew || newFrame.Target != dest {
			t.Fatalf("new frame mismatch: %+v", newFrame)
		}
		if newFrame.Inbound == nil || newFrame.Inbound.Source != inbound.Source || newFrame.Inbound.Local != inbound.Local {
			t.Fatalf("source/local mismatch: %+v", newFrame.Inbound)
		}
		var keep FrameMetadata
		if err := keep.Unmarshal(br, false); err != nil {
			t.Fatal(err)
		}
		if keep.SessionStatus != SessionStatusKeep || !keep.Option.Has(OptionData) || keep.SessionID != 77 {
			t.Fatalf("keep frame mismatch: %+v", keep)
		}
		if useUDP && keep.Target != dest {
			t.Fatalf("UDP target mismatch: %+v", keep.Target)
		}
		payloadRest := make([]byte, 6)
		if _, err := io.ReadFull(br, payloadRest); err != nil || !bytes.Equal(payloadRest, []byte{0, 4, 9, 8, 7, 6}) {
			t.Fatalf("payload drain = %v, err = %v", payloadRest, err)
		}
		var end FrameMetadata
		if err := end.Unmarshal(br, false); err != nil {
			t.Fatal(err)
		}
		if end.SessionStatus != SessionStatusEnd || !end.Option.Has(OptionError) {
			t.Fatalf("end frame mismatch: %+v", end)
		}
	}
}

func TestLabBMuxUnmarshalKeepStream(t *testing.T) {
	wireBuffer := buf.New()
	meta := FrameMetadata{SessionID: 9, SessionStatus: SessionStatusKeep, Option: OptionData}
	if err := meta.WriteTo(wireBuffer); err != nil {
		t.Fatal(err)
	}
	one := append([]byte(nil), wireBuffer.Bytes()...)
	wireBuffer.Release()
	wire := bytes.Repeat(one, 8192)
	raw := bytes.NewReader(wire)
	br := labBBuffered(raw)
	for i := 0; i < 8192; i++ {
		var got FrameMetadata
		if err := got.Unmarshal(br, false); err != nil {
			t.Fatal(err)
		}
		if got.SessionID != 9 || got.SessionStatus != SessionStatusKeep || !got.Option.Has(OptionData) {
			t.Fatalf("frame %d mismatch: %+v", i, got)
		}
	}
}

func TestLabBMuxLargeStreamAndSpareCapacity(t *testing.T) {
	sizes := []int{1, 7000, 333, 5000, 8192, 17}
	var expected []byte
	mb := make(buf.MultiBuffer, 0, len(sizes)+2)
	for i, size := range sizes {
		b := buf.New()
		v := b.Extend(int32(size))
		for j := range v {
			v[j] = byte((i*31 + j*7) % 251)
		}
		expected = append(expected, v...)
		mb = append(mb, b)
	}
	var out labBCaptureWriter
	w := NewWriter(12, net.TCPDestination(net.IPAddress([]byte{1, 1, 1, 1}), 80), &out, protocol.TransferTypeStream, [8]byte{}, nil)
	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}
	br := labBBuffered(bytes.NewReader(out.data.Bytes()))
	var actual []byte
	for {
		var meta FrameMetadata
		err := meta.Unmarshal(br, false)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		chunkSize, err := br.ReadUint16()
		if err != nil {
			t.Fatal(err)
		}
		chunk := make([]byte, chunkSize)
		if _, err := io.ReadFull(br, chunk); err != nil {
			t.Fatal(err)
		}
		actual = append(actual, chunk...)
	}
	if !bytes.Equal(actual, expected) {
		t.Fatalf("stream payload mismatch: got %d bytes, want %d", len(actual), len(expected))
	}

	out.data.Reset()
	spare := make(buf.MultiBuffer, 1, 2)
	spare[0] = buf.New()
	spare[0].Write([]byte{4, 3, 2, 1})
	if err := w.WriteMultiBuffer(spare); err != nil {
		t.Fatal(err)
	}
	if out.data.Len() == 0 {
		t.Fatal("spare-capacity path emitted no frame")
	}
}

func TestLabBMuxPacketReader(t *testing.T) {
	valid := []byte{0, 3, 5, 6, 7}
	r := NewPacketReader(labBBuffered(bytes.NewReader(valid)), nil)
	mb, err := r.ReadMultiBuffer()
	if err != nil || len(mb) != 1 || !bytes.Equal(mb[0].Bytes(), []byte{5, 6, 7}) {
		t.Fatalf("valid packet: mb=%v err=%v", mb, err)
	}
	buf.ReleaseMulti(mb)
	if _, err = r.ReadMultiBuffer(); err != io.EOF {
		t.Fatalf("second packet read error = %v", err)
	}

	tooLarge := make([]byte, 2)
	binary.BigEndian.PutUint16(tooLarge, uint16(buf.Size)+1)
	r = NewPacketReader(bytes.NewReader(tooLarge), nil)
	if _, err = r.ReadMultiBuffer(); err == nil {
		t.Fatal("oversized packet was accepted")
	}

	r = NewPacketReader(labBBuffered(bytes.NewReader([]byte{0, 4, 1, 2})), nil)
	if _, err = r.ReadMultiBuffer(); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated packet error = %v", err)
	}
	r = NewPacketReader(labBBuffered(bytes.NewReader([]byte{1})), nil)
	if _, err = r.ReadMultiBuffer(); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated size error = %v", err)
	}
}

func TestLabBDNSTCPReader(t *testing.T) {
	r := dns.NewTCPReader(buf.NewReader(bytes.NewReader([]byte{0, 3, 1, 2, 3, 0, 2, 4, 5})))
	for _, want := range [][]byte{{1, 2, 3}, {4, 5}} {
		b, err := r.ReadMessage()
		if err != nil || !bytes.Equal(b.Bytes(), want) {
			t.Fatalf("DNS message = %v, err=%v, want=%v", b, err, want)
		}
		b.Release()
	}
	if _, err := r.ReadMessage(); err != io.EOF {
		t.Fatalf("DNS EOF = %v", err)
	}
	large := make([]byte, 2)
	binary.BigEndian.PutUint16(large, uint16(buf.Size)+1)
	r = dns.NewTCPReader(buf.NewReader(bytes.NewReader(large)))
	if _, err := r.ReadMessage(); err == nil {
		t.Fatal("oversized DNS message was accepted")
	}
}
