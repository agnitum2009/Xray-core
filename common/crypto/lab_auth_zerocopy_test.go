package crypto

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
)

type labSz struct{}

func (labSz) SizeBytes() int32 { return 2 }

func (labSz) Decode(b []byte) (uint16, error) { return binary.BigEndian.Uint16(b), nil }

func newAuth(t *testing.T) *AEADAuthenticator {
	c, err := aes.NewCipher(make([]byte, 16))
	if err != nil {
		t.Fatal(err)
	}
	g, err := cipher.NewGCM(c)
	if err != nil {
		t.Fatal(err)
	}
	return &AEADAuthenticator{
		AEAD:                    g,
		NonceGenerator:          GenerateAEADNonceWithSize(12),
		AdditionalDataGenerator: GenerateEmptyBytes(),
	}
}

func sealRec(t *testing.T, a *AEADAuthenticator, p []byte) []byte {
	ct, err := a.Seal(nil, p)
	if err != nil {
		t.Fatal(err)
	}
	r := make([]byte, 2+len(ct))
	binary.BigEndian.PutUint16(r, uint16(len(ct)))
	copy(r[2:], ct)
	return r
}

func TestLabAuthBigRecord(t *testing.T) {
	p1 := bytes.Repeat([]byte("a"), 10000)
	p2 := bytes.Repeat([]byte("b"), 18000)
	gen := newAuth(t)
	stream := append(sealRec(t, gen, p1), sealRec(t, gen, p2)...)
	var tail [2]byte
	binary.BigEndian.PutUint16(tail[:], uint16(gen.Overhead()))
	stream = append(stream, tail[:]...)

	r := NewAuthenticationReader(newAuth(t), labSz{}, bytes.NewReader(stream), protocol.TransferTypeStream, nil)
	var out []byte
	for {
		mb, err := r.ReadMultiBuffer()
		for _, b := range mb {
			out = append(out, b.Bytes()...)
		}
		buf.ReleaseMulti(mb)
		if err != nil {
			if err != io.EOF {
				t.Fatal(err)
			}
			break
		}
	}
	want := append(append([]byte(nil), p1...), p2...)
	if !bytes.Equal(out, want) {
		t.Fatalf("got %d bytes want %d", len(out), len(want))
	}
}

type labCopyAuth struct {
	inner Authenticator
}

func (l labCopyAuth) NonceSize() int { return l.inner.NonceSize() }
func (l labCopyAuth) Overhead() int  { return l.inner.Overhead() }
func (l labCopyAuth) Seal(dst, p []byte) ([]byte, error) {
	return l.inner.Seal(dst, p)
}
func (l labCopyAuth) Open(_, ct []byte) ([]byte, error) {
	return l.inner.Open(nil, ct)
}

func TestLabAuthLargeRecordNonInPlaceFallback(t *testing.T) {
	p1 := bytes.Repeat([]byte("c"), 12000)
	p2 := bytes.Repeat([]byte("d"), 16384)
	gen := newAuth(t)
	stream := append(sealRec(t, gen, p1), sealRec(t, gen, p2)...)
	var tail [2]byte
	binary.BigEndian.PutUint16(tail[:], uint16(gen.Overhead()))
	stream = append(stream, tail[:]...)

	r := NewAuthenticationReader(labCopyAuth{inner: newAuth(t)}, labSz{}, bytes.NewReader(stream), protocol.TransferTypeStream, nil)
	var out []byte
	for {
		mb, err := r.ReadMultiBuffer()
		for _, b := range mb {
			out = append(out, b.Bytes()...)
		}
		buf.ReleaseMulti(mb)
		if err != nil {
			if err != io.EOF {
				t.Fatal(err)
			}
			break
		}
	}
	want := append(append([]byte(nil), p1...), p2...)
	if !bytes.Equal(out, want) {
		t.Fatalf("fallback path got %d bytes want %d", len(out), len(want))
	}
}
