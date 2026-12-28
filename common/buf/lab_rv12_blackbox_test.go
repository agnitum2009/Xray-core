package buf_test

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func labRVTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	ch := make(chan *net.TCPConn, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			ch <- nil
			return
		}
		tcp, ok := conn.(*net.TCPConn)
		if !ok {
			conn.Close()
			ch <- nil
			return
		}
		ch <- tcp
	}()
	cliConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	srv := <-ch
	if srv == nil {
		cliConn.Close()
		t.Fatalf("accept failed")
	}
	cli, ok := cliConn.(*net.TCPConn)
	if !ok {
		cliConn.Close()
		srv.Close()
		t.Fatalf("client connection is not *net.TCPConn")
	}
	t.Cleanup(func() {
		cli.Close()
		srv.Close()
	})
	return cli, srv
}

func labRVTDrainN(r buf.Reader, n int, deadline time.Duration) ([]byte, error) {
	type labRVTReadResult struct {
		data []byte
		err  error
	}
	ch := make(chan labRVTReadResult, 1)
	go func() {
		var out []byte
		var readErr error
		for len(out) < n {
			mb, err := r.ReadMultiBuffer()
			if len(mb) > 0 {
				for _, b := range mb {
					if b != nil {
						out = append(out, b.Bytes()...)
					}
				}
				buf.ReleaseMulti(mb)
			}
			if err != nil {
				readErr = err
				break
			}
		}
		ch <- labRVTReadResult{data: out, err: readErr}
	}()
	select {
	case res := <-ch:
		if res.err != nil && len(res.data) < n {
			return res.data, res.err
		}
		if len(res.data) < n {
			return res.data, fmt.Errorf("short read: got %d, want %d", len(res.data), n)
		}
		return res.data, nil
	case <-time.After(deadline):
		return nil, fmt.Errorf("read timeout")
	}
}

func labRVTChunk(seq int) []byte {
	b := make([]byte, 48)
	for i := range b {
		b[i] = byte(seq*37 + i*11 + 5)
	}
	b[0] = byte(seq >> 24)
	b[1] = byte(seq >> 16)
	b[2] = byte(seq >> 8)
	b[3] = byte(seq)
	return b
}

func labRVTMakeData(n int, seed byte) []byte {
	out := make([]byte, n)
	x := uint32(seed)*2654435761 + 12345
	for i := range out {
		x = x*1664525 + 1013904223
		out[i] = byte(x >> 24)
	}
	return out
}

type labRVTCount struct {
	mu sync.Mutex
	v  int64
}

func (c *labRVTCount) Value() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.v
}

func (c *labRVTCount) Set(v int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.v
	c.v = v
	return old
}

func (c *labRVTCount) Add(delta int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.v
	c.v += delta
	return old
}

func TestLabRVTBulkThenTricklePromptDelivery(t *testing.T) {
	ct, st := labRVTCPPair(t)
	r := buf.NewReader(ct)

	block := make([]byte, 64*1024)
	for i := range block {
		block[i] = byte(i*31 + 7)
	}
	bulk := bytes.Repeat(block, 32)

	writeDone := make(chan error, 1)
	go func() {
		_, err := st.Write(bulk)
		writeDone <- err
	}()

	got, err := labRVTDrainN(r, len(bulk), 5*time.Second)
	if err != nil {
		t.Fatalf("bulk read failed: %v", err)
	}
	if len(got) != len(bulk) {
		t.Fatalf("bulk length = %d, want %d", len(got), len(bulk))
	}
	if !bytes.Equal(got, bulk) {
		t.Fatalf("bulk content mismatch")
	}
	if werr := <-writeDone; werr != nil {
		t.Fatalf("bulk write failed: %v", werr)
	}

	var pending []byte
	for seq := 0; seq < 60; seq++ {
		chunk := labRVTChunk(seq)
		if _, err := st.Write(chunk); err != nil {
			t.Fatalf("round %d write: %v", seq, err)
		}
		time.Sleep(300 * time.Microsecond)
		for len(pending) < len(chunk) {
			need := len(chunk) - len(pending)
			part, err := labRVTDrainN(r, need, 500*time.Millisecond)
			if err != nil {
				t.Fatalf("round %d read: %v", seq, err)
			}
			pending = append(pending, part...)
		}
		gotChunk := pending[:len(chunk)]
		if !bytes.Equal(gotChunk, chunk) {
			t.Fatalf("round %d chunk mismatch: got %x want %x", seq, gotChunk, chunk)
		}
		rest := pending[len(chunk):]
		if len(rest) == 0 {
			pending = nil
		} else {
			pending = append([]byte(nil), rest...)
		}
	}
}

func TestLabRVTStatCounterExactAcrossPhases(t *testing.T) {
	ct, st := labRVTCPPair(t)
	cnt := &labRVTCount{}
	sc := &stat.CounterConnection{Connection: ct, ReadCounter: cnt}
	r := buf.NewReader(sc)

	seg1 := labRVTMakeData(32*1024, 1)
	small := make([][]byte, 4)
	for j := range small {
		small[j] = labRVTMakeData(100, byte(20+j))
	}
	seg3 := labRVTMakeData(300*1024, 3)

	want := make([]byte, 0, len(seg1)+400+len(seg3))
	want = append(want, seg1...)
	for _, s := range small {
		want = append(want, s...)
	}
	want = append(want, seg3...)

	writeErr := make(chan error, 1)
	go func() {
		writeAll := func(b []byte) error {
			_, err := st.Write(b)
			return err
		}
		if err := writeAll(seg1); err != nil {
			writeErr <- err
			return
		}
		time.Sleep(5 * time.Millisecond)
		for j := 0; j < 4; j++ {
			if err := writeAll(small[j]); err != nil {
				writeErr <- err
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
		time.Sleep(5 * time.Millisecond)
		if err := writeAll(seg3); err != nil {
			writeErr <- err
			return
		}
		writeErr <- st.CloseWrite()
	}()

	type labRVTReadAllResult struct {
		data []byte
		err  error
	}
	resCh := make(chan labRVTReadAllResult, 1)
	go func() {
		var got []byte
		var readErr error
		for {
			mb, err := r.ReadMultiBuffer()
			if len(mb) > 0 {
				for _, b := range mb {
					if b != nil {
						got = append(got, b.Bytes()...)
					}
				}
				buf.ReleaseMulti(mb)
			}
			if err != nil {
				if err != io.EOF {
					readErr = err
				}
				break
			}
		}
		resCh <- labRVTReadAllResult{data: got, err: readErr}
	}()

	var res labRVTReadAllResult
	select {
	case res = <-resCh:
	case <-time.After(6 * time.Second):
		t.Fatalf("reading timed out")
	}
	if res.err != nil {
		t.Fatalf("read failed: %v", res.err)
	}
	if werr := <-writeErr; werr != nil {
		t.Fatalf("write failed: %v", werr)
	}
	if !bytes.Equal(res.data, want) {
		t.Fatalf("data mismatch: got %d bytes, want %d bytes", len(res.data), len(want))
	}
	if v := cnt.Value(); v != int64(len(want)) {
		t.Fatalf("counter = %d, want %d", v, len(want))
	}
}

func TestLabRVTConcurrentStreamsIntegrity(t *testing.T) {
	const numStreams = 12
	const streamSize = 512 * 1024

	type labRVTStreamResult struct {
		idx  int
		data []byte
		err  error
	}
	results := make(chan labRVTStreamResult, numStreams)
	wants := make([][]byte, numStreams)

	for i := 0; i < numStreams; i++ {
		cli, srv := labRVTCPPair(t)
		want := labRVTMakeData(streamSize, byte(i+1))
		wants[i] = want
		go func(idx int, cliConn, srvConn *net.TCPConn, send []byte) {
			werrCh := make(chan error, 1)
			go func() {
				_, werr := srvConn.Write(send)
				if werr != nil {
					srvConn.Close()
					werrCh <- werr
					return
				}
				werrCh <- srvConn.CloseWrite()
			}()

			r := buf.NewReader(cliConn)
			var got []byte
			var rerr error
			for {
				mb, err := r.ReadMultiBuffer()
				if len(mb) > 0 {
					for _, b := range mb {
						if b != nil {
							got = append(got, b.Bytes()...)
						}
					}
					buf.ReleaseMulti(mb)
				}
				if err != nil {
					if err != io.EOF {
						rerr = err
					}
					break
				}
			}
			werr := <-werrCh
			if rerr == nil {
				rerr = werr
			}
			results <- labRVTStreamResult{idx: idx, data: got, err: rerr}
		}(i, cli, srv, want)
	}

	gotAll := make([][]byte, numStreams)
	errAll := make([]error, numStreams)
	deadline := time.After(10 * time.Second)
	for received := 0; received < numStreams; received++ {
		select {
		case res := <-results:
			gotAll[res.idx] = res.data
			errAll[res.idx] = res.err
		case <-deadline:
			t.Fatalf("timed out waiting for streams, received %d/%d", received, numStreams)
		}
	}
	for i := 0; i < numStreams; i++ {
		if errAll[i] != nil {
			t.Fatalf("stream %d error: %v", i, errAll[i])
		}
		if len(gotAll[i]) != streamSize {
			t.Fatalf("stream %d length = %d, want %d", i, len(gotAll[i]), streamSize)
		}
		if !bytes.Equal(gotAll[i], wants[i]) {
			t.Fatalf("stream %d content mismatch", i)
		}
	}
}

func TestLabRVTResetNeverHangsManyTimes(t *testing.T) {
	for round := 0; round < 15; round++ {
		func() {
			ct, st := labRVTCPPair(t)
			defer ct.Close()
			defer st.Close()

			data := labRVTMakeData(4096, byte(round))
			if _, err := st.Write(data); err != nil {
				t.Fatalf("round %d write: %v", round, err)
			}
			r := buf.NewReader(ct)

			preCh := make(chan error, 1)
			go func() {
				mb, err := r.ReadMultiBuffer()
				if len(mb) > 0 {
					buf.ReleaseMulti(mb)
				}
				preCh <- err
			}()
			select {
			case err := <-preCh:
				if err != nil {
					t.Fatalf("round %d pre-read: %v", round, err)
				}
			case <-time.After(time.Second):
				t.Fatalf("round %d pre-read timeout", round)
			}

			_ = st.SetLinger(0)
			_ = st.Close()

			errCh := make(chan error, 1)
			go func() {
				for {
					mb, err := r.ReadMultiBuffer()
					if len(mb) > 0 {
						buf.ReleaseMulti(mb)
					}
					if err != nil {
						errCh <- err
						return
					}
				}
			}()
			select {
			case <-errCh:
			case <-time.After(time.Second):
				t.Fatalf("round %d hung after peer close", round)
			}
		}()
	}
}
