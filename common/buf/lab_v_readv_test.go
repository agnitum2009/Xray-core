package buf_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

const labVCConcurrentConns = 8

func labVCDialPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("labVC listen: %v", err)
	}
	defer ln.Close()
	client, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("labVC dial: %v", err)
	}
	if tl, ok := ln.(*net.TCPListener); ok {
		_ = tl.SetDeadline(time.Now().Add(time.Second))
	}
	server, err := ln.Accept()
	if err != nil {
		_ = client.Close()
		t.Fatalf("labVC accept: %v", err)
	}
	return client, server
}

func labVCWriteAll(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func labVCMakeTemplate(n int, seed uint32) []byte {
	b := make([]byte, n)
	x := seed
	for i := range b {
		x = x*1664525 + 1013904223
		b[i] = byte(x >> 24)
	}
	return b
}

func labVCSmallChunk(seq uint64) []byte {
	b := make([]byte, 64)
	binary.BigEndian.PutUint64(b[:8], seq)
	for i := 8; i < len(b); i++ {
		b[i] = byte(seq) + byte(i)
	}
	return b
}

func labVCReadAllBytes(r buf.Reader) ([]byte, error) {
	var out []byte
	for {
		mb, err := r.ReadMultiBuffer()
		if len(mb) > 0 {
			for _, b := range mb {
				out = append(out, b.Bytes()...)
			}
			buf.ReleaseMulti(mb)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			return out, err
		}
	}
}

type labVCFixedReader struct {
	data []byte
}

func (r *labVCFixedReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n := copy(p, r.data)
	for n < len(p) {
		m := copy(p[n:], r.data)
		if m == 0 {
			break
		}
		n += m
	}
	return n, nil
}

func labVCRaceEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if (s.Key == "-race" || s.Key == "race") && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestLabVCResetDoesNotHang(t *testing.T) {
	client, server := labVCDialPair(t)
	defer client.Close()
	defer server.Close()

	r := buf.NewReader(client)
	errCh := make(chan error, 1)
	dataReady := make(chan struct{})
	var readyOnce sync.Once
	go func() {
		var total int64
		for {
			mb, err := r.ReadMultiBuffer()
			if len(mb) > 0 {
				for _, b := range mb {
					total += int64(len(b.Bytes()))
				}
				buf.ReleaseMulti(mb)
				if total >= 64*1024 {
					readyOnce.Do(func() { close(dataReady) })
				}
			}
			if err != nil {
				errCh <- err
				return
			}
		}
	}()

	_ = server.SetWriteDeadline(time.Now().Add(2 * time.Second))
	payload := labVCMakeTemplate(64*1024, 11)
	if err := labVCWriteAll(server, payload); err != nil {
		t.Fatalf("labVC server write: %v", err)
	}
	_ = server.SetWriteDeadline(time.Time{})

	select {
	case <-dataReady:
	case <-time.After(time.Second):
		t.Fatal("labVC client did not consume initial payload before RST")
	}

	if tc, ok := server.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = server.Close()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("labVC reader returned nil error after RST")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("labVC ReadMultiBuffer hung after TCP RST")
	}
}

func TestLabVCTrickleSmallChunksNoDelay(t *testing.T) {
	client, server := labVCDialPair(t)
	defer client.Close()
	defer server.Close()

	r := buf.NewReader(client)
	large := labVCMakeTemplate(128*1024, 17)
	writeErrCh := make(chan error, 1)
	go func() {
		writeErrCh <- labVCWriteAll(server, large)
	}()

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	gotLarge := 0
	for gotLarge < len(large) {
		mb, err := r.ReadMultiBuffer()
		if len(mb) > 0 {
			for _, b := range mb {
				gotLarge += len(b.Bytes())
			}
			buf.ReleaseMulti(mb)
		}
		if err != nil {
			_ = client.SetReadDeadline(time.Time{})
			t.Fatalf("labVC initial read: %v", err)
		}
	}
	_ = client.SetReadDeadline(time.Time{})

	select {
	case err := <-writeErrCh:
		if err != nil {
			t.Fatalf("labVC initial write: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("labVC initial write timeout")
	}

	var pending []byte
	for seq := uint64(0); seq < 60; seq++ {
		chunk := labVCSmallChunk(seq)
		_ = server.SetWriteDeadline(time.Now().Add(time.Second))
		if err := labVCWriteAll(server, chunk); err != nil {
			t.Fatalf("labVC round %d write: %v", seq, err)
		}
		_ = server.SetWriteDeadline(time.Time{})
		_ = client.SetReadDeadline(time.Now().Add(time.Second))
		for len(pending) < len(chunk) {
			mb, err := r.ReadMultiBuffer()
			if len(mb) > 0 {
				for _, b := range mb {
					pending = append(pending, b.Bytes()...)
				}
				buf.ReleaseMulti(mb)
			}
			if err != nil {
				_ = client.SetReadDeadline(time.Time{})
				t.Fatalf("labVC round %d read: %v", seq, err)
			}
		}
		_ = client.SetReadDeadline(time.Time{})
		got := append([]byte(nil), pending[:len(chunk)]...)
		pending = pending[len(chunk):]
		if !bytes.Equal(got, chunk) {
			t.Fatalf("labVC round %d mismatch", seq)
		}
	}
}

func TestLabVCConcurrentIntegrity(t *testing.T) {
	template := labVCMakeTemplate(2*1024*1024, 23)
	wantHash := sha256.Sum256(template)
	errCh := make(chan error, labVCConcurrentConns)
	var wg sync.WaitGroup
	var allConns []net.Conn
	defer func() {
		for _, c := range allConns {
			_ = c.Close()
		}
	}()

	for i := 0; i < labVCConcurrentConns; i++ {
		client, server := labVCDialPair(t)
		allConns = append(allConns, client, server)
		wg.Add(1)
		go func(idx int, client net.Conn, server net.Conn) {
			defer wg.Done()
			defer client.Close()
			defer server.Close()

			writeErrCh := make(chan error, 1)
			go func() {
				err := labVCWriteAll(server, template)
				if err == nil {
					if tc, ok := server.(*net.TCPConn); ok {
						err = tc.CloseWrite()
					} else {
						err = server.Close()
					}
				}
				if err != nil {
					_ = server.Close()
				}
				writeErrCh <- err
			}()

			r := buf.NewReader(client)
			h := sha256.New()
			var total int64
			var readErr error
			for {
				mb, err := r.ReadMultiBuffer()
				if len(mb) > 0 {
					for _, b := range mb {
						data := b.Bytes()
						_, _ = h.Write(data)
						total += int64(len(data))
					}
					buf.ReleaseMulti(mb)
				}
				if err != nil {
					if !errors.Is(err, io.EOF) {
						readErr = err
					}
					break
				}
			}

			if readErr != nil {
				_ = server.Close()
			}
			var werr error
			select {
			case werr = <-writeErrCh:
			case <-time.After(2 * time.Second):
				_ = server.Close()
				werr = fmt.Errorf("write wait timeout")
			}
			if readErr != nil {
				errCh <- fmt.Errorf("labVC conn %d read: %w", idx, readErr)
				return
			}
			if werr != nil {
				errCh <- fmt.Errorf("labVC conn %d write: %w", idx, werr)
				return
			}
			if total != int64(len(template)) {
				errCh <- fmt.Errorf("labVC conn %d got %d bytes, want %d", idx, total, len(template))
				return
			}
			var gotHash [32]byte
			copy(gotHash[:], h.Sum(nil))
			if gotHash != wantHash {
				errCh <- fmt.Errorf("labVC conn %d hash mismatch", idx)
			}
		}(i, client, server)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		for _, c := range allConns {
			_ = c.Close()
		}
		select {
		case <-done:
		case <-time.After(time.Second):
		}
		t.Fatal("labVC concurrent transfer timed out")
	}
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

func TestLabVCShortReadAndRelease(t *testing.T) {
	client, server := labVCDialPair(t)
	defer client.Close()
	defer server.Close()

	expected := labVCMakeTemplate(50*1024, 424242)
	sizes := []int{1, 17, 500, 9000, 3}
	writeErrCh := make(chan error, 1)
	go func() {
		_ = server.SetWriteDeadline(time.Now().Add(4 * time.Second))
		err := func() error {
			pos := 0
			idx := 0
			for pos < len(expected) {
				n := sizes[idx%len(sizes)]
				idx++
				if n > len(expected)-pos {
					n = len(expected) - pos
				}
				if err := labVCWriteAll(server, expected[pos:pos+n]); err != nil {
					return err
				}
				pos += n
			}
			return nil
		}()
		_ = server.SetWriteDeadline(time.Time{})
		_ = server.Close()
		writeErrCh <- err
	}()

	r := buf.NewReader(client)
	readDone := make(chan error, 1)
	go func() {
		_ = client.SetReadDeadline(time.Now().Add(4 * time.Second))
		got, err := labVCReadAllBytes(r)
		if err != nil {
			readDone <- err
			return
		}
		if !bytes.Equal(got, expected) {
			readDone <- fmt.Errorf("labVC data mismatch: got %d bytes want %d", len(got), len(expected))
			return
		}
		readDone <- nil
	}()

	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("labVC short-read test: %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = client.Close()
		_ = server.Close()
		t.Fatal("labVC short-read test timed out")
	}

	select {
	case err := <-writeErrCh:
		if err != nil {
			t.Fatalf("labVC short-read writer: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("labVC short-read writer timeout")
	}
}

func TestLabVCSingleReaderAllocGuard(t *testing.T) {
	if labVCRaceEnabled() {
		t.Skip("skip alloc threshold under -race instrumentation")
	}
	fixed := &labVCFixedReader{data: labVCMakeTemplate(8192, 7)}
	direct := &buf.SingleReader{Reader: fixed}
	var viaIface buf.Reader = buf.NewReader(fixed)
	for i := 0; i < 16; i++ {
		mb, err := viaIface.ReadMultiBuffer()
		if err != nil {
			t.Fatalf("labVC warmup read %d: %v", i, err)
		}
		for _, b := range mb {
			if b != nil {
				b.Release()
			}
		}
		buf.ReleaseMulti(mb)
	}
	directAllocs := testing.AllocsPerRun(2000, func() {
		mb, _ := direct.ReadMultiBuffer()
		for _, b := range mb {
			if b != nil {
				b.Release()
			}
		}
		buf.ReleaseMulti(mb)
	})
	if directAllocs > 0.05 {
		t.Fatalf("labVC direct SingleReader allocs per read = %.4f, want <= 0.05", directAllocs)
	}
	ifaceAllocs := testing.AllocsPerRun(2000, func() {
		mb, _ := viaIface.ReadMultiBuffer()
		for _, b := range mb {
			if b != nil {
				b.Release()
			}
		}
		buf.ReleaseMulti(mb)
	})
	if ifaceAllocs > 1.05 {
		t.Fatalf("labVC interface SingleReader allocs per read = %.4f, want <= 1.05", ifaceAllocs)
	}
}
