package mux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
)

type labMWSpyWriter struct {
	calls     int
	callBytes []int
	chunks    [][]byte
	data      []byte
	retErr    error
}

func (s *labMWSpyWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	s.calls++
	total := 0
	for _, b := range mb {
		if b == nil {
			continue
		}
		s.chunks = append(s.chunks, append([]byte(nil), b.Bytes()...))
		total += int(b.Len())
		s.data = append(s.data, b.Bytes()...)
	}
	s.callBytes = append(s.callBytes, total)
	buf.ReleaseMulti(mb)
	return s.retErr
}

type labMWDecodedFrame struct {
	meta    FrameMetadata
	payload []byte
	wireLen int
}

func labMWDecodeFrames(data []byte) ([]labMWDecodedFrame, error) {
	r := bytes.NewReader(data)
	var frames []labMWDecodedFrame
	for r.Len() > 0 {
		start := len(data) - r.Len()
		var meta FrameMetadata
		if err := meta.Unmarshal(r, false); err != nil {
			return nil, err
		}
		var lenBuf [2]byte
		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			return nil, err
		}
		n := int(binary.BigEndian.Uint16(lenBuf[:]))
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
		end := len(data) - r.Len()
		frames = append(frames, labMWDecodedFrame{meta: meta, payload: payload, wireLen: end - start})
	}
	return frames, nil
}

func labMWRequireWholeFramePerBuffer(t *testing.T, chunks [][]byte) {
	t.Helper()
	for i, c := range chunks {
		frames, err := labMWDecodeFrames(c)
		if err != nil || len(frames) != 1 || len(frames[0].payload) == 0 {
			t.Fatalf("buffer %d is not a single complete non-empty frame: frames=%d len=%d err=%v", i, len(frames), len(c), err)
		}
	}
}

func labMWMakeBuffer(data []byte) *buf.Buffer {
	b := buf.New()
	if _, err := b.Write(data); err != nil {
		panic(err)
	}
	return b
}

func TestLabMuxStreamMergesWrites(t *testing.T) {
	spy := &labMWSpyWriter{}
	w := NewWriter(1, net.TCPDestination(net.LocalHostIP, 443), spy, protocol.TransferTypeStream, [8]byte{0, 1, 2, 3, 4, 5, 6, 7}, nil)

	var input []byte
	var mb buf.MultiBuffer
	for i := 0; i < 10; i++ {
		chunk := make([]byte, 4096)
		for j := range chunk {
			chunk[j] = byte((i*4096 + j) % 251)
		}
		input = append(input, chunk...)
		mb = append(mb, labMWMakeBuffer(chunk))
	}

	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatalf("WriteMultiBuffer: %v", err)
	}
	if spy.calls != 1 {
		t.Fatalf("expected 1 downstream call, got %d", spy.calls)
	}

	frames, err := labMWDecodeFrames(spy.data)
	if err != nil {
		t.Fatalf("decode frames: %v", err)
	}
	if len(frames) < 5 {
		t.Fatalf("expected at least 5 frames, got %d", len(frames))
	}
	labMWRequireWholeFramePerBuffer(t, spy.chunks)

	var got []byte
	for i, f := range frames {
		if f.meta.Option&OptionData == 0 {
			t.Fatalf("frame %d missing OptionData", i)
		}
		if len(f.payload) == 0 || len(f.payload) > 8192 {
			t.Fatalf("frame %d payload length %d out of range", i, len(f.payload))
		}
		if i == 0 && f.meta.SessionStatus != SessionStatusNew {
			t.Fatalf("first frame status = %v, want New", f.meta.SessionStatus)
		}
		if i > 0 && f.meta.SessionStatus != SessionStatusKeep {
			t.Fatalf("frame %d status = %v, want Keep", i, f.meta.SessionStatus)
		}
		got = append(got, f.payload...)
	}
	if !bytes.Equal(got, input) {
		t.Fatalf("decoded payload mismatch: got %d bytes, want %d", len(got), len(input))
	}
}

func TestLabMuxFollowupStatusAndOrder(t *testing.T) {
	spy := &labMWSpyWriter{}
	w := NewWriter(7, net.TCPDestination(net.LocalHostIP, 80), spy, protocol.TransferTypeStream, [8]byte{}, nil)

	first := bytes.Repeat([]byte{'A'}, 3000)
	second := bytes.Repeat([]byte{'B'}, 5000)

	if err := w.WriteMultiBuffer(buf.MultiBuffer{labMWMakeBuffer(first)}); err != nil {
		t.Fatalf("first WriteMultiBuffer: %v", err)
	}
	if err := w.WriteMultiBuffer(buf.MultiBuffer{labMWMakeBuffer(second)}); err != nil {
		t.Fatalf("second WriteMultiBuffer: %v", err)
	}
	if spy.calls != 2 {
		t.Fatalf("expected 2 downstream calls, got %d", spy.calls)
	}

	frames, err := labMWDecodeFrames(spy.data)
	if err != nil {
		t.Fatalf("decode frames: %v", err)
	}
	if len(frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(frames))
	}
	if frames[0].meta.SessionStatus != SessionStatusNew {
		t.Fatalf("frame 0 status = %v, want New", frames[0].meta.SessionStatus)
	}
	if frames[1].meta.SessionStatus != SessionStatusKeep {
		t.Fatalf("frame 1 status = %v, want Keep", frames[1].meta.SessionStatus)
	}

	got := append(append([]byte{}, frames[0].payload...), frames[1].payload...)
	want := append(append([]byte{}, first...), second...)
	if !bytes.Equal(got, want) {
		t.Fatalf("payload order mismatch")
	}
}

func TestLabMuxPacketFramesAndCompaction(t *testing.T) {
	spy := &labMWSpyWriter{}
	w := NewWriter(9, net.UDPDestination(net.LocalHostIP, 53), spy, protocol.TransferTypePacket, [8]byte{}, nil)

	var packets [][]byte
	var mb buf.MultiBuffer
	for i := 0; i < 5; i++ {
		pkt := make([]byte, 600)
		for j := range pkt {
			pkt[j] = byte((i*600 + j) % 253)
		}
		packets = append(packets, pkt)
		mb = append(mb, labMWMakeBuffer(pkt))
	}

	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatalf("WriteMultiBuffer: %v", err)
	}
	if spy.calls != 1 {
		t.Fatalf("expected 1 downstream call, got %d", spy.calls)
	}

	frames, err := labMWDecodeFrames(spy.data)
	if err != nil {
		t.Fatalf("decode frames: %v", err)
	}
	if len(frames) != 5 {
		t.Fatalf("expected 5 frames, got %d", len(frames))
	}

	totalWire := 0
	for i, f := range frames {
		totalWire += f.wireLen
		if f.meta.Option&OptionData == 0 {
			t.Fatalf("frame %d missing OptionData", i)
		}
		if !bytes.Equal(f.payload, packets[i]) {
			t.Fatalf("frame %d payload mismatch", i)
		}
		if i == 0 && f.meta.SessionStatus != SessionStatusNew {
			t.Fatalf("frame 0 status = %v, want New", f.meta.SessionStatus)
		}
		if i > 0 && f.meta.SessionStatus != SessionStatusKeep {
			t.Fatalf("frame %d status = %v, want Keep", i, f.meta.SessionStatus)
		}
	}
	if totalWire != len(spy.data) {
		t.Fatalf("frame wire sum %d != captured %d", totalWire, len(spy.data))
	}
	if len(spy.callBytes) != 1 || spy.callBytes[0] != len(spy.data) {
		t.Fatalf("compacted call bytes %v != captured %d", spy.callBytes, len(spy.data))
	}
	labMWRequireWholeFramePerBuffer(t, spy.chunks)
}

func TestLabMuxNoTinyTailFramesBetweenBuffers(t *testing.T) {
	spy := &labMWSpyWriter{}
	w := NewWriter(11, net.TCPDestination(net.LocalHostIP, 443), spy, protocol.TransferTypeStream, [8]byte{}, nil)
	var expected []byte
	mb := buf.MultiBuffer{}
	for i, sz := range []int{32768, 32768, 12345, 32768, 4096} {
		b := buf.NewWithSize(int32(sz))
		data := bytes.Repeat([]byte{byte(i + 3)}, sz)
		_, _ = b.Write(data)
		expected = append(expected, data...)
		mb = append(mb, b)
	}
	if err := w.WriteMultiBuffer(mb); err != nil {
		t.Fatal(err)
	}
	frames, err := labMWDecodeFrames(spy.data)
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	for i, f := range frames {
		got = append(got, f.payload...)
		if i < len(frames)-1 && len(f.payload) < 8000 {
			t.Fatalf("frame %d has tiny intermediate payload %d (per-input-buffer tail)", i, len(f.payload))
		}
	}
	if !bytes.Equal(got, expected) {
		t.Fatalf("stream bytes mismatch: got %d want %d", len(got), len(expected))
	}
}

func TestLabMuxWriteErrorReleasesRemaining(t *testing.T) {
	wantErr := errors.New("labmw downstream failure")
	spy := &labMWSpyWriter{retErr: wantErr}
	w := NewWriter(3, net.TCPDestination(net.LocalHostIP, 443), spy, protocol.TransferTypeStream, [8]byte{}, nil)

	var mb buf.MultiBuffer
	for i := 0; i < 20; i++ {
		chunk := make([]byte, 4096)
		for j := range chunk {
			chunk[j] = byte(i)
		}
		mb = append(mb, labMWMakeBuffer(chunk))
	}

	err := w.WriteMultiBuffer(mb)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected error %v, got %v", wantErr, err)
	}
	if spy.calls != 1 {
		t.Fatalf("expected 1 downstream call, got %d", spy.calls)
	}
	if len(spy.data) == 0 {
		t.Fatal("expected failed write data to be captured")
	}
}
