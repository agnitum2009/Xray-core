package bytespool

import "sync"

const (
	numPools  = 4
	sizeMulti = 4
)

var poolSize = [numPools]int32{2048, 8192, 32768, 131072}

// legacyPools keeps GetPool's historical []byte element contract for external callers.
// It is unused by internal Alloc/Free so typed pointer pools never mix element types.
var legacyPools = [numPools]sync.Pool{
	{New: func() any { return make([]byte, 2048) }},
	{New: func() any { return make([]byte, 8192) }},
	{New: func() any { return make([]byte, 32768) }},
	{New: func() any { return make([]byte, 131072) }},
}

var (
	pool2K   = sync.Pool{New: func() any { return new([2048]byte) }}
	pool8K   = sync.Pool{New: func() any { return new([8192]byte) }}
	pool32K  = sync.Pool{New: func() any { return new([32768]byte) }}
	pool128K = sync.Pool{New: func() any { return new([131072]byte) }}
)

// GetPool returns a sync.Pool yielding []byte values, preserving the stable API contract.
func GetPool(size int32) *sync.Pool {
	for i := 0; i < numPools; i++ {
		if size <= poolSize[i] {
			return &legacyPools[i]
		}
	}
	return nil
}

func get2K() []byte {
	p := pool2K.Get().(*[2048]byte)
	return p[:]
}

func get8K() []byte {
	p := pool8K.Get().(*[8192]byte)
	return p[:]
}

func get32K() []byte {
	p := pool32K.Get().(*[32768]byte)
	return p[:]
}

func get128K() []byte {
	p := pool128K.Get().(*[131072]byte)
	return p[:]
}

func put2K(b []byte) {
	pool2K.Put((*[2048]byte)(b[:2048]))
}

func put8K(b []byte) {
	pool8K.Put((*[8192]byte)(b[:8192]))
}

func put32K(b []byte) {
	pool32K.Put((*[32768]byte)(b[:32768]))
}

func put128K(b []byte) {
	pool128K.Put((*[131072]byte)(b[:131072]))
}

// Alloc returns a byte slice from a size-class pool (pool-sized length) or a new slice for very large requests.
func Alloc(size int32) []byte {
	if size <= 2048 {
		return get2K()
	}
	if size <= 8192 {
		return get8K()
	}
	if size <= 32768 {
		return get32K()
	}
	if size <= 131072 {
		return get128K()
	}
	return make([]byte, size)
}

// Free returns a pooled backing array by pointer without boxing a slice header.
func Free(b []byte) {
	c := cap(b)
	if c == 0 {
		return
	}
	b = b[:c]
	if c >= 131072 {
		put128K(b)
		return
	}
	if c >= 32768 {
		put32K(b)
		return
	}
	if c >= 8192 {
		put8K(b)
		return
	}
	if c >= 2048 {
		put2K(b)
	}
}
