package proxy_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/proxy"
)

type labBCKScriptReader struct {
	mu    sync.Mutex
	queue []buf.MultiBuffer
	errs  []error
	idx   int
	input *bytes.Reader
}

func (r *labBCKScriptReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.input != nil {
		_, _ = io.ReadAll(r.input)
	}
	if r.idx >= len(r.queue) {
		return nil, io.EOF
	}
	mb := r.queue[r.idx]
	var err error
	if r.idx < len(r.errs) {
		err = r.errs[r.idx]
	}
	r.queue[r.idx] = nil
	r.idx++
	return mb, err
}

type labBCKMultiReader interface {
	ReadMultiBuffer() (buf.MultiBuffer, error)
}

type labBCKReadOutcome struct {
	data   []byte
	sawNil bool
	err    error
}

func labBCKCollect(r labBCKMultiReader, timeout time.Duration) labBCKReadOutcome {
	ch := make(chan labBCKReadOutcome, 1)
	go func() {
		var got []byte
		sawNil := false
		for {
			mb, err := r.ReadMultiBuffer()
			if len(mb) > 0 {
				for _, b := range mb {
					if b == nil {
						sawNil = true
						continue
					}
					got = append(got, b.Bytes()...)
				}
				buf.ReleaseMulti(mb)
			}
			if err != nil {
				if err == io.EOF {
					ch <- labBCKReadOutcome{data: got, sawNil: sawNil}
					return
				}
				ch <- labBCKReadOutcome{data: got, sawNil: sawNil, err: err}
				return
			}
		}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case out := <-ch:
		return out
	case <-timer.C:
		return labBCKReadOutcome{err: fmt.Errorf("timeout after %s", timeout)}
	}
}

func labBCKBuildScript(n int) ([]buf.MultiBuffer, []byte, error) {
	queue := make([]buf.MultiBuffer, 0, n)
	expected := make([]byte, 0, n*100)
	for k := 0; k < n; k++ {
		block := make([]byte, 100)
		for i := range block {
			block[i] = byte((k*37 + i*11) % 251)
		}
		block[0] = byte(k >> 24)
		block[1] = byte(k >> 16)
		block[2] = byte(k >> 8)
		block[3] = byte(k)
		b := buf.New()
		nw, err := b.Write(block)
		if err != nil {
			return nil, nil, fmt.Errorf("write block %d: %v", k, err)
		}
		if nw != len(block) {
			return nil, nil, fmt.Errorf("short write block %d: %d != %d", k, nw, len(block))
		}
		queue = append(queue, buf.MultiBuffer{b})
		expected = append(expected, block...)
	}
	return queue, expected, nil
}

func labBCKConfigureNoPadding(state *proxy.TrafficState) {
	state.NumberOfPacketToFilter = 0
	state.Outbound.WithinPaddingBuffers = false
	state.Outbound.CurrentCommand = 1
	state.Outbound.RemainingCommand = 0
	state.Outbound.RemainingContent = 0
	state.Outbound.RemainingPadding = 0
	state.Outbound.DownlinkReaderDirectCopy = false
}

func TestLabBCKEndToEndNonTLSWriterToReader(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	sendConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer sendConn.Close()

	recvConn, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer recvConn.Close()

	deadline := time.Now().Add(6 * time.Second)
	_ = sendConn.SetDeadline(deadline)
	_ = recvConn.SetDeadline(deadline)

	uuid := make([]byte, 16)
	for i := range uuid {
		uuid[i] = byte(i + 1)
	}

	header := []byte("GET /api/data HTTP/1.1\r\nHost: local.test\r\n\r\n")
	const bodyLen = 3 * 1024 * 1024
	stream := make([]byte, 0, len(header)+bodyLen)
	stream = append(stream, header...)
	for i := 0; i < bodyLen; i++ {
		stream = append(stream, byte((i*17+i/1024)%251))
	}

	wstate := proxy.NewTrafficState(uuid)
	wstate.IsTLS = false
	wstate.IsTLS12orAbove = false
	wstate.EnableXtls = false
	wstate.NumberOfPacketToFilter = 3
	w := proxy.NewVisionWriter(buf.NewWriter(sendConn), wstate, true, context.Background(), sendConn, nil, nil)

	rstate := proxy.NewTrafficState(uuid)
	vr := proxy.NewVisionReader(buf.NewReader(recvConn), rstate, true, context.Background(), recvConn, new(bytes.Reader), new(bytes.Buffer), nil)

	writeCh := make(chan error, 1)
	go func() {
		sizes := []int{1, 7, 8192, 137, 4096, 33, 20000}
		pos := 0
		si := 0
		var werr error
		for pos < len(stream) {
			sz := sizes[si%len(sizes)]
			si++
			if sz > len(stream)-pos {
				sz = len(stream) - pos
			}
			mb := make(buf.MultiBuffer, 0, 3)
			remaining := sz
			for remaining > 0 {
				n := remaining
				if n > int(buf.Size) {
					n = int(buf.Size)
				}
				b := buf.New()
				nw, err := b.Write(stream[pos : pos+n])
				if err != nil || nw != n {
					b.Release()
					if err == nil {
						err = fmt.Errorf("short write %d != %d", nw, n)
					}
					werr = err
					break
				}
				mb = append(mb, b)
				pos += n
				remaining -= n
			}
			if werr != nil {
				buf.ReleaseMulti(mb)
				break
			}
			if err := w.WriteMultiBuffer(mb); err != nil {
				werr = err
				break
			}
		}
		if tc, ok := sendConn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		writeCh <- werr
	}()

	out := labBCKCollect(vr, 8*time.Second)
	if out.err != nil {
		t.Fatalf("read failed: %v", out.err)
	}
	if out.sawNil {
		t.Fatal("reader returned nil buffer element")
	}
	var writeErr error
	select {
	case writeErr = <-writeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not finish")
	}
	if writeErr != nil {
		t.Fatalf("write failed: %v", writeErr)
	}
	if len(out.data) != len(stream) {
		t.Fatalf("length mismatch: got %d want %d", len(out.data), len(stream))
	}
	gotSum := sha256.Sum256(out.data)
	wantSum := sha256.Sum256(stream)
	if gotSum != wantSum {
		t.Fatalf("sha256 mismatch: got %x want %x", gotSum, wantSum)
	}
}

func labBCKRunScriptSubtest(t *testing.T, withInput bool) {
	t.Helper()
	const n = 30
	queue, expected, err := labBCKBuildScript(n)
	if err != nil {
		t.Fatalf("build script: %v", err)
	}
	uuid := make([]byte, 16)
	for i := range uuid {
		uuid[i] = byte(i + 11)
	}
	rstate := proxy.NewTrafficState(uuid)
	labBCKConfigureNoPadding(rstate)
	var input *bytes.Reader
	if withInput {
		input = bytes.NewReader(bytes.Repeat([]byte{0xAB}, 50))
	} else {
		input = new(bytes.Reader)
	}
	rawInput := new(bytes.Buffer)
	mock := &labBCKScriptReader{queue: queue}
	if withInput {
		mock.input = input
	}
	vr := proxy.NewVisionReader(mock, rstate, false, context.Background(), nil, input, rawInput, nil)
	out := labBCKCollect(vr, 4*time.Second)
	if out.err != nil {
		t.Fatalf("read failed: %v", out.err)
	}
	if out.sawNil {
		t.Fatal("reader returned nil buffer element")
	}
	if !bytes.Equal(out.data, expected) {
		t.Fatalf("content mismatch: got %d bytes want %d", len(out.data), len(expected))
	}
}

func TestLabBCKReaderNonPaddingNoNilAndOrder(t *testing.T) {
	t.Run("EmptyInput", func(t *testing.T) {
		labBCKRunScriptSubtest(t, false)
	})
	t.Run("PrefilledInput", func(t *testing.T) {
		labBCKRunScriptSubtest(t, true)
	})
}

func labBCKWorker(id int) error {
	const n = 40
	queue, expected, err := labBCKBuildScript(n)
	if err != nil {
		return fmt.Errorf("worker %d build: %v", id, err)
	}
	uuid := make([]byte, 16)
	for i := range uuid {
		uuid[i] = byte((id*31 + i + 1) % 251)
	}
	rstate := proxy.NewTrafficState(uuid)
	labBCKConfigureNoPadding(rstate)
	vr := proxy.NewVisionReader(&labBCKScriptReader{queue: queue}, rstate, false, context.Background(), nil, new(bytes.Reader), new(bytes.Buffer), nil)
	var got []byte
	for {
		mb, e := vr.ReadMultiBuffer()
		if len(mb) > 0 {
			for _, b := range mb {
				if b == nil {
					buf.ReleaseMulti(mb)
					return fmt.Errorf("worker %d: nil buffer element", id)
				}
				got = append(got, b.Bytes()...)
			}
			buf.ReleaseMulti(mb)
		}
		if e != nil {
			if e != io.EOF {
				return fmt.Errorf("worker %d read: %v", id, e)
			}
			break
		}
	}
	if !bytes.Equal(got, expected) {
		return fmt.Errorf("worker %d content mismatch: got %d want %d", id, len(got), len(expected))
	}
	return nil
}

func TestLabBCKConcurrentReadersRace(t *testing.T) {
	const workers = 12
	resCh := make(chan error, workers)
	for g := 0; g < workers; g++ {
		go func(id int) {
			resCh <- labBCKWorker(id)
		}(g)
	}
	timer := time.NewTimer(6 * time.Second)
	defer timer.Stop()
	var failures []string
	for i := 0; i < workers; i++ {
		select {
		case err := <-resCh:
			if err != nil {
				failures = append(failures, err.Error())
			}
		case <-timer.C:
			t.Fatalf("timeout waiting for workers: got %d of %d", i, workers)
		}
	}
	if len(failures) > 0 {
		t.Fatalf("%d workers failed: %v", len(failures), failures)
	}
}

func TestLabBCKUnpaddingRoundTripSmoke(t *testing.T) {
	const iterations = 50
	uuidBytes := make([]byte, 16)
	for i := range uuidBytes {
		uuidBytes[i] = byte(i + 21)
	}
	state := proxy.NewTrafficState(uuidBytes)
	uuidForPadding := uuidBytes
	uuidPtr := &uuidForPadding
	seeds := []uint32{64, 128, 16, 128}
	ctx := context.Background()
	for i := 0; i < iterations; i++ {
		contentLen := (i % 200) + 1
		content := make([]byte, contentLen)
		for j := range content {
			content[j] = byte((i*23 + j*7 + 3) % 253)
		}
		inBuf := buf.New()
		nw, err := inBuf.Write(content)
		if err != nil || nw != len(content) {
			t.Fatalf("iter %d write input: n=%d err=%v", i, nw, err)
		}
		cmd := proxy.CommandPaddingContinue
		if i == iterations-1 {
			cmd = proxy.CommandPaddingEnd
		}
		padded := proxy.XtlsPadding(inBuf, cmd, uuidPtr, false, ctx, seeds)
		if padded == nil {
			t.Fatalf("iter %d: XtlsPadding returned nil", i)
		}
		unpadded := proxy.XtlsUnpadding(padded, state, true, ctx)
		if unpadded == nil {
			t.Fatalf("iter %d: XtlsUnpadding returned nil", i)
		}
		got := append([]byte(nil), unpadded.Bytes()...)
		unpadded.Release()
		if !bytes.Equal(got, content) {
			t.Fatalf("iter %d content mismatch: got %d want %d", i, len(got), len(content))
		}
	}
}
