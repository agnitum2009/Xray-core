package proxy

import (
	"bytes"
	"context"
	crand "crypto/rand"
	mathrand "math/rand/v2"
	"net"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

type labWBSRecordConn struct {
	net.Conn
	written bytes.Buffer
}

func (c *labWBSRecordConn) Write(b []byte) (int, error) { return c.written.Write(b) }

type labWBSRecordWriter struct{ mb buf.MultiBuffer }

func (w *labWBSRecordWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.mb = append(w.mb, mb...)
	return nil
}

func labWBSTlsRecord(typ byte, n int) []byte {
	r := make([]byte, 5+n)
	r[0], r[1], r[2], r[3], r[4] = typ, 3, 3, byte(n>>8), byte(n)
	_, _ = crand.Read(r[5:])
	return r
}

func labWBSToMultiBuffer(b []byte) buf.MultiBuffer {
	var mb buf.MultiBuffer
	for len(b) > 0 {
		x := buf.New()
		n, _ := x.Write(b[:min(len(b), int(buf.Size))])
		b = b[n:]
		mb = append(mb, x)
	}
	return mb
}

func labWBSRun(t *testing.T, timeout time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatal("test timed out")
	}
}

func labWBSCollectUnpadded(padded *labWBSRecordWriter, reader *TrafficState, isUplink bool) []byte {
	var content []byte
	for _, b := range padded.mb {
		nb := XtlsUnpadding(b, reader, isUplink, context.Background())
		content = append(content, nb.Bytes()...)
		nb.Release()
	}
	return content
}

func TestLabWBSSwitchesOnBackToBackRecords(t *testing.T) {
	labWBSRun(t, 5*time.Second, func() {
		uuid := make([]byte, 16)
		_, _ = crand.Read(uuid)

		up := append(labWBSTlsRecord(0x14, 1), labWBSTlsRecord(0x17, 53)...)
		down := labWBSTlsRecord(0x16, 1679)
		for range 8 {
			up = append(up, labWBSTlsRecord(0x17, 16401)...)
			down = append(down, labWBSTlsRecord(0x17, 16401)...)
		}

		cases := []struct {
			name    string
			stream  []byte
			batches []int
			want    int
		}{
			{"upload, first batch ends on the boundary", up, []int{64}, 64},
			{"upload, 8 KiB first batch", up, []int{8192}, 64},
			{"upload, boundary inside a short batch", up, []int{100}, 64},
			{"download, records cut by every batch", down, []int{1684, 8192, 16384}, 1684 + 16406},
			{"download, 64 KiB batches", down, []int{1684}, 1684 + 3*16406},
		}
		for _, c := range cases {
			state := NewTrafficState(uuid)
			state.NumberOfPacketToFilter = 0
			state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

			padded, raw := &labWBSRecordWriter{}, &labWBSRecordConn{}
			w := NewVisionWriter(padded, state, true, context.Background(), raw, nil, nil)
			for i, j := 0, 0; i < len(c.stream); j++ {
				n := 65536
				if j < len(c.batches) {
					n = c.batches[j]
				}
				n = min(n, len(c.stream)-i)
				if err := w.WriteMultiBuffer(labWBSToMultiBuffer(c.stream[i : i+n])); err != nil {
					t.Fatalf("%s: %v", c.name, err)
				}
				i += n
			}

			reader := NewTrafficState(uuid)
			content := labWBSCollectUnpadded(padded, reader, true)
			if reader.Inbound.CurrentCommand != int(CommandPaddingDirect) {
				t.Errorf("%s: padding did not end with CommandPaddingDirect", c.name)
			}
			if len(content) != c.want {
				t.Errorf("%s: padding ended at %d, want %d", c.name, len(content), c.want)
			}
			combined := make([]byte, 0, len(content)+raw.written.Len())
			combined = append(combined, content...)
			combined = append(combined, raw.written.Bytes()...)
			if !bytes.Equal(combined, c.stream) {
				t.Errorf("%s: padded %d + raw %d bytes do not match the stream", c.name, len(content), raw.written.Len())
			}
		}
	})
}

func TestLabWBSNonTLSNeverSwitches(t *testing.T) {
	labWBSRun(t, 5*time.Second, func() {
		uuid := make([]byte, 16)
		_, _ = crand.Read(uuid)
		state := NewTrafficState(uuid)
		state.IsTLS = false
		state.IsTLS12orAbove = true
		state.NumberOfPacketToFilter = 0
		state.EnableXtls = true

		stream := make([]byte, 0, 65536)
		stream = append(stream, []byte("GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")...)
		stream = append(stream, 0x17, 0x03, 0x03, 0x40, 0x00)
		for len(stream) < 65536 {
			stream = append(stream, byte('A'+len(stream)%26))
			if len(stream)%97 == 0 {
				stream = append(stream, 0x17, 0x03, 0x03, 0x20, 0x20)
			}
		}
		stream = stream[:65536]

		padded, raw := &labWBSRecordWriter{}, &labWBSRecordConn{}
		w := NewVisionWriter(padded, state, true, context.Background(), raw, nil, nil)
		for off := 0; off < len(stream); {
			n := min(7000, len(stream)-off)
			if err := w.WriteMultiBuffer(labWBSToMultiBuffer(stream[off : off+n])); err != nil {
				t.Fatal(err)
			}
			off += n
		}
		if !state.Outbound.IsPadding {
			t.Fatal("non-TLS traffic unexpectedly disabled padding")
		}
		if raw.written.Len() != 0 {
			t.Fatalf("non-TLS traffic wrote %d raw bytes", raw.written.Len())
		}
		reader := NewTrafficState(uuid)
		content := labWBSCollectUnpadded(padded, reader, true)
		want := append([]byte(nil), stream...)
		got := append([]byte(nil), content...)
		if !bytes.Equal(got, want) {
			t.Fatalf("unpadded non-TLS mismatch: got %d bytes, want %d", len(got), len(want))
		}
	})
}

func TestLabWBSByteFragmentedAndRandomSegments(t *testing.T) {
	labWBSRun(t, 5*time.Second, func() {
		uuid := make([]byte, 16)
		_, _ = crand.Read(uuid)
		stream := append(labWBSTlsRecord(0x14, 1), labWBSTlsRecord(0x17, 53)...)
		for range 6 {
			stream = append(stream, labWBSTlsRecord(0x17, 16401)...)
		}

		state := NewTrafficState(uuid)
		state.NumberOfPacketToFilter = 0
		state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true
		padded, raw := &labWBSRecordWriter{}, &labWBSRecordConn{}
		w := NewVisionWriter(padded, state, true, context.Background(), raw, nil, nil)

		rng := mathrand.New(mathrand.NewPCG(711, 712))
		writePiece := func(p []byte, split bool) {
			var mb buf.MultiBuffer
			if !split {
				mb = labWBSToMultiBuffer(p)
			} else {
				segments := 2 + rng.IntN(4)
				for len(p) > 0 {
					n := max(1, len(p)/segments)
					n = min(n, len(p))
					b := buf.New()
					_, _ = b.Write(p[:n])
					mb = append(mb, b)
					p = p[n:]
					segments = max(1, segments-1)
				}
			}
			if err := w.WriteMultiBuffer(mb); err != nil {
				t.Fatal(err)
			}
		}
		// First write ends inside the body of the second record (offset 37, header of record
		// ended at 11), so cross-write body tracking carries recordRemaining=27, recordType=0x17
		// without cutting a record header across writes.
		writePiece(stream[:37], true)
		for off := 37; off < 200; {
			n := min(7, 200-off)
			writePiece(stream[off:off+n], false)
			off += n
		}
		for off := 200; off < len(stream); {
			n := 1 + rng.IntN(17000)
			n = min(n, len(stream)-off)
			writePiece(stream[off:off+n], true)
			off += n
		}

		if state.Outbound.IsPadding {
			t.Fatal("writer did not switch to direct mode")
		}
		reader := NewTrafficState(uuid)
		content := labWBSCollectUnpadded(padded, reader, true)
		combined := append([]byte(nil), content...)
		combined = append(combined, raw.written.Bytes()...)
		if !bytes.Equal(combined, stream) {
			t.Fatalf("reconstructed stream mismatch: got %d, want %d", len(combined), len(stream))
		}
		validBoundary := len(content) == 0
		for boundary := 0; boundary < len(stream); {
			if boundary == len(content) {
				validBoundary = true
			}
			if boundary+5 > len(stream) {
				break
			}
			length := int(stream[boundary+3])<<8 | int(stream[boundary+4])
			boundary += 5 + length
		}
		if !validBoundary {
			t.Fatalf("padding ended at non-record boundary %d", len(content))
		}
		if len(content) < len(stream) && stream[len(content)] != 0x17 {
			t.Fatalf("remaining stream starts with %#x, want TLS app data", stream[len(content)])
		}
	})
}

func TestLabWBSNoAllocTlsRecordEnd(t *testing.T) {
	if labPaddingRaceBuild() {
		t.Skip("allocation test disabled in race builds")
	}
	labWBSRun(t, 5*time.Second, func() {
		ad := labWBSTlsRecord(0x17, 100)
		data := append(append(append([]byte(nil), ad...), ad...), ad[:50]...)
		mb := make(buf.MultiBuffer, 0, len(data))
		for off := 0; off < len(data); {
			n := min(1+off%13, len(data)-off)
			b := buf.New()
			_, _ = b.Write(data[off : off+n])
			mb = append(mb, b)
			off += n
		}
		defer labCRelease(mb)

		end, remaining, lastType := tlsRecordEnd(mb, 0, 0)
		if end != 210 || remaining != 55 || lastType != 0x17 {
			t.Fatalf("got (%d, %d, %#x), want (210, 55, 0x17)", end, remaining, lastType)
		}
		carried := labWBSToMultiBuffer(ad[60:])
		carried = append(carried, labWBSToMultiBuffer(ad)...)
		defer labCRelease(carried)
		end, remaining, lastType = tlsRecordEnd(carried, 45, 0x17)
		if end != 150 || remaining != 0 || lastType != 0x17 {
			t.Fatalf("carried got (%d, %d, %#x), want (150, 0, 0x17)", end, remaining, lastType)
		}

		allocs := testing.AllocsPerRun(500, func() {
			_, _, _ = tlsRecordEnd(mb, 0, 0)
		})
		if allocs > 0.05 {
			t.Fatalf("tlsRecordEnd allocated %v per run", allocs)
		}
	})
}

func TestLabWBSWriterToReaderPipeInteroperability(t *testing.T) {
	labWBSRun(t, 6*time.Second, func() {
		uuid := make([]byte, 16)
		_, _ = crand.Read(uuid)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()

		dialCh := make(chan net.Conn, 1)
		errCh := make(chan error, 1)
		go func() {
			c, aerr := ln.Accept()
			if aerr != nil {
				errCh <- aerr
				return
			}
			dialCh <- c
		}()
		rawClient, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer rawClient.Close()
		var rawServer net.Conn
		select {
		case rawServer = <-dialCh:
		case aerr := <-errCh:
			t.Fatal(aerr)
		case <-time.After(2 * time.Second):
			t.Fatal("accept timeout")
		}
		defer rawServer.Close()

		var stream []byte
		stream = append(stream, labWBSTlsRecord(0x14, 1)...)
		stream = append(stream, labWBSTlsRecord(0x17, 53)...)
		for range 24 {
			stream = append(stream, labWBSTlsRecord(0x17, 16401)...)
		}

		wstate := NewTrafficState(uuid)
		wstate.NumberOfPacketToFilter = 0
		wstate.IsTLS, wstate.IsTLS12orAbove, wstate.EnableXtls = true, true, true

		rstate := NewTrafficState(uuid)
		rstate.NumberOfPacketToFilter = 0

		w := NewVisionWriter(buf.NewWriter(rawClient), wstate, true, context.Background(), rawClient, nil, nil)
		vr := NewVisionReader(buf.NewReader(rawServer), rstate, true, context.Background(), rawServer, new(bytes.Reader), new(bytes.Buffer), nil)

		type readResult struct {
			data []byte
			err  error
		}
		resCh := make(chan readResult, 1)
		go func() {
			var got []byte
			_ = rawServer.SetReadDeadline(time.Now().Add(4 * time.Second))
			for len(got) < len(stream) {
				mb, rerr := vr.ReadMultiBuffer()
				for _, b := range mb {
					if b != nil {
						got = append(got, b.Bytes()...)
					}
				}
				buf.ReleaseMulti(mb)
				if rerr != nil {
					resCh <- readResult{data: got, err: rerr}
					return
				}
			}
			resCh <- readResult{data: got}
		}()

		// 37 lands inside a record body (carries rem=27), 29 completes that carried record at
		// relative offset 27 (< len(mb)) exercising the exact head/rest split into raw write.
		sizes := []int{37, 29, 17000, 3, 8192, 40961, 64, 23}
		for off, j := 0, 0; off < len(stream); j++ {
			n := min(sizes[j%len(sizes)], len(stream)-off)
			if err := w.WriteMultiBuffer(labWBSToMultiBuffer(stream[off : off+n])); err != nil {
				t.Fatalf("WriteMultiBuffer: %v", err)
			}
			off += n
		}

		select {
		case rr := <-resCh:
			if rr.err != nil {
				t.Fatalf("VisionReader error after %d bytes: %v", len(rr.data), rr.err)
			}
			if !bytes.Equal(rr.data, stream) {
				t.Fatalf("end-to-end stream mismatch: got %d bytes, want %d", len(rr.data), len(stream))
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for VisionReader to receive all bytes")
		}
		if wstate.Outbound.IsPadding {
			t.Fatal("writer IsPadding still true after TLS1.3 bulk stream")
		}
	})
}

// TestLabWBSHeaderSplitContract pins upstream PR #7452's documented tracking-loss
// rule (write ending inside a <5 byte record header sets remaining=-1) and
// recovery on the next write that starts at a record boundary.
func TestLabWBSHeaderSplitContract(t *testing.T) {
	uuid := make([]byte, 16)
	_, _ = crand.Read(uuid)
	state := NewTrafficState(uuid)
	state.NumberOfPacketToFilter = 0
	state.IsTLS, state.IsTLS12orAbove, state.EnableXtls = true, true, true

	padded, raw := &labWBSRecordWriter{}, &labWBSRecordConn{}
	w := NewVisionWriter(padded, state, true, context.Background(), raw, nil, nil)

	// 3 bytes cut inside a 5-byte record header -> tracking lost (remaining=-1)
	if err := w.WriteMultiBuffer(labWBSToMultiBuffer([]byte{0x14, 0x03, 0x03})); err != nil {
		t.Fatal(err)
	}
	if w.recordRemaining != -1 {
		t.Fatalf("expected recordRemaining=-1 on cut header, got %d", w.recordRemaining)
	}
	// Next write starts mid-header/mid-record and does not start at a boundary -> still padded
	mid := labWBSTlsRecord(0x17, 100)
	if err := w.WriteMultiBuffer(labWBSToMultiBuffer(mid[20:80])); err != nil {
		t.Fatal(err)
	}
	if w.recordRemaining != -1 {
		t.Fatalf("expected tracking still lost on mid-ciphertext write, got %d", w.recordRemaining)
	}
	// Fresh write starting exactly on a valid record boundary recovers and switches
	fresh := append(labWBSTlsRecord(0x17, 100), labWBSTlsRecord(0x17, 16401)...)
	if err := w.WriteMultiBuffer(labWBSToMultiBuffer(fresh)); err != nil {
		t.Fatal(err)
	}
	if state.Outbound.IsPadding {
		t.Fatal("expected recovery to switch once a fresh aligned record sequence arrives")
	}
}
