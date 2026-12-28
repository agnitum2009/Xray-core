package encoding_test

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/encoding"
)

type labVSRecorder struct {
	mu         sync.Mutex
	data       bytes.Buffer
	calls      int
	blocks     int
	total      int64
	closeCount int
	intCount   int
}

func (r *labVSRecorder) WriteMultiBuffer(mb buf.MultiBuffer) error {
	r.mu.Lock()
	r.calls++
	for _, b := range mb {
		if !b.IsEmpty() {
			r.blocks++
			r.total += int64(b.Len())
			_, _ = r.data.Write(b.Bytes())
		}
	}
	r.mu.Unlock()
	buf.ReleaseMulti(mb)
	return nil
}

func (r *labVSRecorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeCount++
	return nil
}

func (r *labVSRecorder) Interrupt() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.intCount++
}

func labVSBuffer(fill byte, n int) *buf.Buffer {
	b := buf.New()
	b.Clear()
	_, _ = b.Write(bytes.Repeat([]byte{fill}, n))
	return b
}

func TestLabVlessStreamCoalesceTCP(t *testing.T) {
	rec := new(labVSRecorder)
	req := &protocol.RequestHeader{Command: protocol.RequestCommandTCP, User: &protocol.MemoryUser{}}
	addons := &encoding.Addons{Flow: ""}
	w := encoding.EncodeBodyAddons(rec, req, addons, nil, true, context.Background(), nil, nil)
	var expected []byte
	mb1 := buf.MultiBuffer{labVSBuffer(0x11, 3000), labVSBuffer(0x22, 3000), labVSBuffer(0x33, 3000)}
	for _, fill := range []byte{0x11, 0x22, 0x33} {
		expected = append(expected, bytes.Repeat([]byte{fill}, 3000)...)
	}
	if err := w.WriteMultiBuffer(mb1); err != nil {
		t.Fatal(err)
	}
	mb2 := buf.MultiBuffer{labVSBuffer(0x44, 100), labVSBuffer(0x55, 100)}
	expected = append(expected, bytes.Repeat([]byte{0x44}, 100)...)
	expected = append(expected, bytes.Repeat([]byte{0x55}, 100)...)
	if err := w.WriteMultiBuffer(mb2); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	got := append([]byte(nil), rec.data.Bytes()...)
	calls := rec.calls
	rec.mu.Unlock()
	if !bytes.Equal(got, expected) || len(got) != 9200 {
		t.Fatalf("unexpected output: got %d bytes", len(got))
	}
	if calls <= 0 || calls > 3 || calls >= 5 {
		t.Fatalf("unexpected inner write calls: %d", calls)
	}
	if err := common.Close(w); err != nil {
		t.Fatal(err)
	}
	common.Interrupt(w)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.closeCount != 1 || rec.intCount != 1 {
		t.Fatalf("close/interrupt not forwarded: %d/%d", rec.closeCount, rec.intCount)
	}
}

func TestLabVlessStreamUDPUnchanged(t *testing.T) {
	rec := new(labVSRecorder)
	req := &protocol.RequestHeader{Command: protocol.RequestCommandUDP, User: &protocol.MemoryUser{}}
	w := encoding.EncodeBodyAddons(rec, req, &encoding.Addons{}, nil, true, context.Background(), nil, nil)
	if _, ok := w.(*encoding.MultiLengthPacketWriter); !ok {
		t.Fatalf("UDP writer type changed: %T", w)
	}
}

func TestLabVlessStreamVisionUnchanged(t *testing.T) {
	var _ net.Conn
	rec := new(labVSRecorder)
	req := &protocol.RequestHeader{Command: protocol.RequestCommandTCP, User: &protocol.MemoryUser{Account: &vless.MemoryAccount{}}}
	addons := &encoding.Addons{Flow: vless.XRV}
	w := encoding.EncodeBodyAddons(rec, req, addons, proxy.NewTrafficState([]byte("0123456789abcdef")), true, context.Background(), nil, nil)
	if _, ok := w.(*proxy.VisionWriter); !ok {
		t.Fatalf("Vision writer type changed: %T", w)
	}
}
