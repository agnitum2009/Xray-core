package proxy

import (
	"context"
	"runtime/debug"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

func labPaddingRaceBuild() bool {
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

func TestLabRandomBelowBoundsAndAllocs(t *testing.T) {
	ctx := context.Background()
	if got := randomBelow(0, ctx); got != 0 {
		t.Fatalf("max=0: got %d, want 0", got)
	}
	for i := 0; i < 100; i++ {
		if got := randomBelow(1, ctx); got != 0 {
			t.Fatalf("max=1: got %d, want 0", got)
		}
	}
	var counts [7]int
	for i := 0; i < 21000; i++ {
		v := randomBelow(7, ctx)
		if v >= 7 {
			t.Fatalf("randomBelow(7) out of range: %d", v)
		}
		counts[v]++
	}
	for i, n := range counts {
		if n < 2100 || n > 4200 {
			t.Fatalf("bucket %d count %d outside [2100,4200]", i, n)
		}
	}
	if labPaddingRaceBuild() {
		return
	}
	if got := testing.AllocsPerRun(1000, func() { _ = randomBelow(65536, ctx) }); got != 0 {
		t.Fatalf("AllocsPerRun = %v, want 0", got)
	}
}

func TestLabXtlsPaddingLayoutAndClamp(t *testing.T) {
	ctx := context.Background()
	seed := []uint32{64, 200, 32, 100}

	for _, longPadding := range []bool{true, false} {
		payload := make([]byte, 100)
		for i := range payload {
			payload[i] = byte(i + 1)
		}
		b := buf.FromBytes(payload)
		uuid := make([]byte, 16)
		for i := range uuid {
			uuid[i] = byte(0xa0 + i)
		}
		uuidArg := uuid
		out := XtlsPadding(b, 1, &uuidArg, longPadding, ctx, seed)
		if uuidArg != nil {
			t.Fatal("userUUID was not cleared")
		}
		data := out.Bytes()
		if len(data) != int(out.Len()) {
			t.Fatal("buffer length mismatch")
		}
		head := data[16:21]
		contentLen := int32(head[1])<<8 | int32(head[2])
		paddingLen := int32(head[3])<<8 | int32(head[4])
		if head[0] != 1 || contentLen != 100 {
			t.Fatalf("unexpected header %v", head)
		}
		if paddingLen < 0 || paddingLen > 99 {
			t.Fatalf("paddingLen %d outside [0,99]", paddingLen)
		}
		if int(paddingLen) != int(out.Len())-21-int(contentLen) {
			t.Fatalf("paddingLen field %d does not match encoded length %d", paddingLen, int(out.Len())-21-int(contentLen))
		}
		for i := 0; i < 100; i++ {
			if data[21+i] != payload[i] {
				t.Fatalf("payload byte %d changed", i)
			}
		}
		out.Release()
	}

	bigContent := make([]byte, buf.Size-25)
	b := buf.FromBytes(bigContent)
	out := XtlsPadding(b, 2, nil, false, ctx, seed)
	data := out.Bytes()
	headerLen := 5
	paddingLen := int(data[3])<<8 | int(data[4])
	wantMax := buf.Size - 21 - len(bigContent)
	if paddingLen != wantMax {
		t.Fatalf("clamped paddingLen = %d, want %d", paddingLen, wantMax)
	}
	if int(out.Len()) != headerLen+len(bigContent)+paddingLen {
		t.Fatalf("unexpected output length %d", out.Len())
	}
	out.Release()
}
