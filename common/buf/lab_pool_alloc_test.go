package buf

import (
	"bytes"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/xtls/xray-core/common/bytespool"
)

func labBufRaceBuild() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" {
			return s.Value == "true"
		}
	}
	return false
}

func TestLabPoolBasic(t *testing.T) {
	b := New()
	if int(b.Available()) != int(Size) {
		t.Fatalf("available=%d want %d", b.Available(), Size)
	}
	if _, err := b.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b.Bytes(), []byte("hello")) {
		t.Fatalf("bytes=%q", b.Bytes())
	}
	b.Release()
}

func TestLabPoolWrap(t *testing.T) {
	data := bytespool.Alloc(32768)
	for i := 0; i < 12000; i++ {
		data[i] = 'x'
	}
	b := FromPoolBytes(data, 12000)
	if b.Len() != 12000 || b.Bytes()[0] != 'x' {
		t.Fatalf("len=%d first=%q", b.Len(), b.Bytes()[0])
	}
	if _, err := b.Write([]byte("end")); err != nil {
		t.Fatal(err)
	}
	if b.Len() != 12003 {
		t.Fatalf("len=%d want 12003", b.Len())
	}
	b.Release()
	lp := bytespool.GetPool(8192)
	v := lp.Get()
	if _, ok := v.([]byte); !ok {
		t.Fatalf("got %T want []byte", v)
	}
	lp.Put(v)
}

func TestLabPoolPointerBorrowMallocs(t *testing.T) {
	if labBufRaceBuild() {
		t.Skip("race runtime adds instrumentation allocations to pools")
	}
	// Warm pools first.
	for range 1024 {
		b := New()
		b.Release()
		p := bytespool.Alloc(8192)
		bytespool.Free(p)
	}
	var m0, m1 runtime.MemStats
	const iterations = 50000

	// bytespool pointer-array borrow/return: formerly boxed a 24-byte slice header on every Free.
	for range 64 {
		p := bytespool.Alloc(8192)
		bytespool.Free(p)
	}
	runtime.ReadMemStats(&m0)
	for range iterations {
		p := bytespool.Alloc(8192)
		bytespool.Free(p)
	}
	runtime.ReadMemStats(&m1)
	bpPerIter := float64(m1.Mallocs-m0.Mallocs) / float64(iterations)

	// newPooledBuffer + Release recycles both header and backing array via pointers.
	runtime.ReadMemStats(&m0)
	for range iterations {
		b := newPooledBuffer()
		b.Release()
	}
	runtime.ReadMemStats(&m1)
	npPerIter := float64(m1.Mallocs-m0.Mallocs) / float64(iterations)

	t.Logf("mallocs/iter: bytespool alloc+free=%.4f, pooledHeader buffer=%.4f", bpPerIter, npPerIter)
	if bpPerIter > 0.1 {
		t.Fatalf("bytespool still boxes slices on heap: %.4f allocs/iter", bpPerIter)
	}
	if npPerIter > 0.1 {
		t.Fatalf("pooledHeader buffer still allocates on pool hit: %.4f allocs/iter", npPerIter)
	}
}

func BenchmarkLabPoolNewRelease(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		x := New()
		x.Release()
	}
}
