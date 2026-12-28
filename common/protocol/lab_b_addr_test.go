package protocol

import (
	"bytes"
	"io"
	"runtime"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
)

func labBParser(portFirst bool) AddressSerializer {
	options := []AddressOption{
		AddressFamilyByte(byte(AddressTypeIPv4), net.AddressFamilyIPv4),
		AddressFamilyByte(byte(AddressTypeDomain), net.AddressFamilyDomain),
		AddressFamilyByte(byte(AddressTypeIPv6), net.AddressFamilyIPv6),
	}
	if portFirst {
		options = append(options, PortThenAddress())
	}
	return NewAddressParser(options...)
}

func labBRefReadPort(b *buf.Buffer, r io.Reader) (net.Port, error) {
	if _, err := b.ReadFullFrom(r, 2); err != nil {
		return 0, err
	}
	return net.PortFromBytes(b.BytesFrom(-2)), nil
}

func labBRefReadAddress(b *buf.Buffer, r io.Reader) (net.Address, error) {
	if _, err := b.ReadFullFrom(r, 1); err != nil {
		return nil, err
	}
	addrType := b.Byte(b.Len() - 1)
	var family net.AddressFamily
	switch addrType {
	case byte(AddressTypeIPv4):
		family = net.AddressFamilyIPv4
	case byte(AddressTypeIPv6):
		family = net.AddressFamilyIPv6
	case byte(AddressTypeDomain):
		family = net.AddressFamilyDomain
	default:
		return nil, errors.New("unknown address type: ", addrType)
	}
	switch family {
	case net.AddressFamilyIPv4:
		if _, err := b.ReadFullFrom(r, 4); err != nil {
			return nil, err
		}
		return net.IPAddress(b.BytesFrom(-4)), nil
	case net.AddressFamilyIPv6:
		if _, err := b.ReadFullFrom(r, 16); err != nil {
			return nil, err
		}
		return net.IPAddress(b.BytesFrom(-16)), nil
	case net.AddressFamilyDomain:
		if _, err := b.ReadFullFrom(r, 1); err != nil {
			return nil, err
		}
		n := int32(b.Byte(b.Len() - 1))
		if _, err := b.ReadFullFrom(r, n); err != nil {
			return nil, err
		}
		domain := string(b.BytesFrom(-n))
		if maybeIPPrefix(domain[0]) {
			addr := net.ParseAddress(domain)
			if addr.Family().IsIP() {
				return addr, nil
			}
		}
		if !isValidDomain(domain) {
			return nil, errors.New("invalid domain name: ", domain)
		}
		return net.DomainAddress(domain), nil
	default:
		panic("impossible")
	}
}

func labBRefRead(portFirst bool, r io.Reader) (net.Address, net.Port, error) {
	b := buf.New()
	defer b.Release()
	if portFirst {
		port, err := labBRefReadPort(b, r)
		if err != nil {
			return nil, 0, err
		}
		addr, err := labBRefReadAddress(b, r)
		if err != nil {
			return nil, 0, err
		}
		return addr, port, nil
	}
	addr, err := labBRefReadAddress(b, r)
	if err != nil {
		return nil, 0, err
	}
	port, err := labBRefReadPort(b, r)
	if err != nil {
		return nil, 0, err
	}
	return addr, port, nil
}

func labBErrorKind(err error) int {
	switch err {
	case nil:
		return 0
	case io.EOF:
		return 1
	case io.ErrUnexpectedEOF:
		return 2
	default:
		return 3
	}
}

func labBSameError(a, b error) bool {
	if labBErrorKind(a) != labBErrorKind(b) {
		return false
	}
	return a == nil || labBErrorKind(a) != 3 || a.Error() == b.Error()
}

func labBAddressString(a net.Address) string {
	if a == nil {
		return "<nil>"
	}
	return a.String()
}

func TestLabBWriteAddressPortZeroAllocAndWire(t *testing.T) {
	domainWire := append([]byte{byte(AddressTypeDomain), 15}, []byte("api.example.org")...)
	domainWire = append(domainWire, 0x20, 0xf3)
	tests := []struct {
		name string
		addr net.Address
		port net.Port
		want []byte
	}{
		{"ipv4", net.IPAddress([]byte{192, 168, 1, 100}), 443, []byte{byte(AddressTypeIPv4), 0xc0, 0xa8, 1, 100, 1, 0xbb}},
		{"ipv6", net.IPAddress([]byte{0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}), 443, []byte{byte(AddressTypeIPv6), 0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0xbb}},
		{"domain", net.DomainAddress("api.example.org"), 8435, domainWire},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := labBParser(false)
			b := buf.New()
			defer b.Release()
			for i := 0; i < 100; i++ {
				b.Clear()
				if err := p.WriteAddressPort(b, test.addr, test.port); err != nil {
					t.Fatal(err)
				}
			}
			runtime.GC()
			var m0, m1 runtime.MemStats
			runtime.ReadMemStats(&m0)
			const n = 20000
			for i := 0; i < n; i++ {
				b.Clear()
				if err := p.WriteAddressPort(b, test.addr, test.port); err != nil {
					t.Fatal(err)
				}
			}
			runtime.ReadMemStats(&m1)
			avg := float64(m1.Mallocs-m0.Mallocs) / n
			// Domain path is 0-alloc; IP path has one inherent allocation from
			// net.Address.IP() (value receiver a[:]), down from baseline's 3 allocs.
			limit := 1.2
			if test.name == "domain" {
				limit = 0.05
			}
			if avg > limit {
				t.Fatalf("allocations/op = %.4f, want <= %.2f (baseline 3)", avg, limit)
			}
			if !bytes.Equal(b.Bytes(), test.want) {
				t.Fatalf("wire = %x, want %x", b.Bytes(), test.want)
			}
		})
	}
}

func TestLabBWriteAddressPortShortBufferFallback(t *testing.T) {
	for _, test := range []struct {
		name string
		addr net.Address
		want []byte
	}{
		{"ipv4", net.IPAddress([]byte{192, 168, 1, 100}), []byte{byte(AddressTypeIPv4), 0xc0}},
		{"domain", net.DomainAddress("abc"), []byte{byte(AddressTypeDomain), 3}},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := buf.New()
			prefix := b.Extend(buf.Size - 2)
			for i := range prefix {
				prefix[i] = 0
			}
			err := labBParser(false).WriteAddressPort(b, test.addr, 443)
			if err == nil {
				t.Fatal("short buffer write unexpectedly succeeded")
			}
			if got := b.Bytes()[buf.Size-2:]; !bytes.Equal(got, test.want) {
				t.Fatalf("partial wire = %x, want %x", got, test.want)
			}
			b.Release()
		})
	}
}

func TestLabBReadAddressPortTruncationDifferential(t *testing.T) {
	tests := []struct {
		name    string
		address []byte
		port    []byte
	}{
		{"ipv4", []byte{1, 192, 168, 1, 100}, []byte{1, 0xbb}},
		{"ipv6", []byte{4, 0x20, 1, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, []byte{0, 53}},
		{"domain", append([]byte{3, 15}, []byte("api.example.org")...), []byte{0x20, 0xfb}},
		{"numeric-domain", append([]byte{3, 7}, []byte("1.2.3.4")...), []byte{0, 80}},
		{"invalid-domain", []byte{3, 3, 'a', '!', 'b'}, []byte{0, 80}},
		{"zero-domain", []byte{3, 0}, []byte{0, 80}},
		{"unknown-type", []byte{9, 1, 2}, []byte{0, 80}},
	}
	for _, portFirst := range []bool{false, true} {
		for _, test := range tests {
			wire := make([]byte, 0, len(test.address)+len(test.port))
			if portFirst {
				wire = append(wire, test.port...)
				wire = append(wire, test.address...)
			} else {
				wire = append(wire, test.address...)
				wire = append(wire, test.port...)
			}
			for n := 0; n <= len(wire); n++ {
				input := wire[:n]
				refReader := bytes.NewReader(input)
				refAddr, refPort, refErr := labBRefRead(portFirst, refReader)
				ib := buf.New()
				ib.Write(input)
				addr, port, err := labBParser(portFirst).ReadAddressPort(nil, ib)
				if !labBSameError(err, refErr) || labBAddressString(addr) != labBAddressString(refAddr) || port != refPort {
					t.Fatalf("portFirst=%v sample=%s trunc=%d: got (%v,%v,%v), ref (%v,%v,%v)", portFirst, test.name, n, addr, port, err, refAddr, refPort, refErr)
				}
				consumed := n - refReader.Len()
				if !bytes.Equal(ib.Bytes(), input[consumed:]) {
					t.Fatalf("portFirst=%v sample=%s trunc=%d: remaining=%x, want=%x", portFirst, test.name, n, ib.Bytes(), input[consumed:])
				}
				ib.Release()
			}

			addr, port, err := labBParser(portFirst).ReadAddressPort(nil, bytes.NewReader(wire))
			refAddr, refPort, refErr := labBRefRead(portFirst, bytes.NewReader(wire))
			if !labBSameError(err, refErr) || labBAddressString(addr) != labBAddressString(refAddr) || port != refPort {
				t.Fatalf("non-buffer reader mismatch for %s", test.name)
			}
		}
	}
}

func TestLabBReadDomainAllocBound(t *testing.T) {
	wire := append([]byte{byte(AddressTypeDomain), 15}, []byte("api.example.org")...)
	wire = append(wire, 0x20, 0xf3)
	p := labBParser(false)
	b := buf.New()
	defer b.Release()
	for i := 0; i < 100; i++ {
		b.Clear()
		b.Write(wire)
		if _, _, err := p.ReadAddressPort(nil, b); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	const n = 20000
	for i := 0; i < n; i++ {
		b.Clear()
		b.Write(wire)
		if _, _, err := p.ReadAddressPort(nil, b); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&m1)
	// Baseline allocated scratch 8KB buffer + domain string + net.domainAddress boxing (4);
	// fast path only allocates the domain string and returned net.Address box (2).
	if avg := float64(m1.Mallocs-m0.Mallocs) / n; avg > 2.2 {
		t.Fatalf("domain read allocs/op = %.3f, want <= 2.2 (baseline 4)", avg)
	}
}
