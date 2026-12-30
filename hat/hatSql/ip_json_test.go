package hatSql

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net/netip"
	"os"
	"testing"
)

type ipJSONCase struct {
	name string
	ip   json.Marshaler
	want string
}

type appendIPv4 SQLIPv4
type appendIPv6 SQLIPv6

func (ip appendIPv4) MarshalJSON() ([]byte, error) {
	var octets [4]byte
	binary.BigEndian.PutUint32(octets[:], uint32(ip))
	return quotedIP(netip.AddrFrom4(octets)), nil
}

func (ip appendIPv6) MarshalJSON() ([]byte, error) {
	return quotedIP(netip.AddrFrom16([16]byte(ip))), nil
}

func quotedIP(addr netip.Addr) []byte {
	// At most eight hex groups, seven colons and two quotes, with no zone.
	var buf [41]byte
	buf[0] = '"'
	text := append(addr.AppendTo(buf[:1]), '"')
	out := make([]byte, len(text))
	copy(out, text)
	return out
}

func (tc ipJSONCase) candidate() json.Marshaler {
	if ip, ok := tc.ip.(SQLIPv4); ok {
		return appendIPv4(ip)
	}
	return appendIPv6(tc.ip.(SQLIPv6))
}

func ipJSONCases() []ipJSONCase {
	v6 := func(s string) SQLIPv6 { return SQLIPv6(netip.MustParseAddr(s).As16()) }
	return []ipJSONCase{
		{"v4zero", SQLIPv4(0), "0.0.0.0"},
		{"v4mixed", SQLIPv4(0xc0000201), "192.0.2.1"},
		{"v4max", SQLIPv4(0xffffffff), "255.255.255.255"},
		{"v6zero", SQLIPv6{}, "::"},
		{"v6loop", v6("::1"), "::1"},
		{"v6tie", v6("2001:0:0:1:0:0:2:3"), "2001::1:0:0:2:3"},
		{"v6max", v6("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"), "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"},
		// The parser rejects mapped addresses, but the public array permits them.
		{"v6mapped", v6("::ffff:192.0.2.1"), "::ffff:192.0.2.1"},
	}
}

func TestSQLIPJSONParity(t *testing.T) {
	for _, tc := range ipJSONCases() {
		t.Run(tc.name, func(t *testing.T) {
			want, err := json.Marshal(tc.want)
			if err != nil {
				t.Fatal(err)
			}
			for _, ip := range []json.Marshaler{tc.ip, tc.candidate()} {
				first, err := ip.MarshalJSON()
				if err != nil || !bytes.Equal(first, want) {
					t.Fatalf("%T first = %q, %v, want %q", ip, first, err, want)
				}
				second, err := ip.MarshalJSON()
				first[0] = '!'
				if err != nil || !bytes.Equal(second, want) {
					t.Fatalf("%T independent result = %q, %v", ip, second, err)
				}
				row, err := json.Marshal(SQLRow{"ip": ip})
				if err != nil || string(row) != "{\"ip\":"+string(want)+"}" {
					t.Fatalf("%T nested row = %q, %v", ip, row, err)
				}
			}
		})
	}
}

// Keep the broader correctness matrix separate from the eight timed cases.
func TestSQLIPJSONBoundaries(t *testing.T) {
	check := func(ip json.Marshaler, addr netip.Addr) {
		t.Helper()
		want, err := json.Marshal(addr.String())
		if err != nil {
			t.Fatal(err)
		}
		for _, encoder := range []json.Marshaler{ip, (ipJSONCase{ip: ip}).candidate()} {
			got, err := encoder.MarshalJSON()
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%T %s = %q, %v, want %q", encoder, addr, got, err, want)
			}
		}
	}

	// Exercise every zero-run placement, including ties and isolated zeros.
	for mask := range 256 {
		var ip SQLIPv6
		for i, group := range [...]uint16{1, 0xf, 0x10, 0xff, 0x100, 0xfff, 0x1000, 0xffff} {
			if mask&(1<<i) != 0 {
				binary.BigEndian.PutUint16(ip[2*i:], group)
			}
		}
		check(ip, netip.AddrFrom16(ip))
	}

	// The public array can contain mapped addresses even though parsing
	// rejects them. Check every decimal width at each octet position.
	for i := range 4 {
		for value := range 256 {
			octets := [4]byte{9, 10, 99, 100}
			octets[i] = byte(value)
			addr := netip.AddrFrom4(octets)
			check(SQLIPv4(binary.BigEndian.Uint32(octets[:])), addr)
			check(SQLIPv6(addr.As16()), netip.AddrFrom16(addr.As16()))
		}
	}
	for bit := range 96 {
		ip := netip.AddrFrom4([4]byte{192, 0, 2, 1}).As16()
		ip[bit/8] ^= 1 << (bit % 8)
		check(SQLIPv6(ip), netip.AddrFrom16(ip))
	}
}

func TestSQLIPJSONAllocations(t *testing.T) {
	if os.Getenv("HATRIE_IP_JSON_ALLOC") != "1" {
		t.Skip("isolated allocation screen only")
	}
	measure := func(ip json.Marshaler) (float64, int) {
		var result []byte
		n := testing.AllocsPerRun(100, func() {
			result, _ = ip.MarshalJSON()
		})
		return n, cap(result)
	}
	for _, tc := range ipJSONCases() {
		for range 3 {
			a, ac := measure(tc.ip)
			b, bc := measure(tc.ip)
			if a != b || ac != bc {
				t.Fatalf("%s unstable controls", tc.name)
			}
		}
	}
	for _, tc := range ipJSONCases() {
		for i := range 3 {
			left, right := tc.ip, tc.candidate()
			if i%2 != 0 {
				left, right = right, left
			}
			a, ac := measure(left)
			b, bc := measure(right)
			if i%2 != 0 {
				a, ac, b, bc = b, bc, a, ac
			}
			t.Logf("%s pair=%d allocs=%.0f/%.0f cap=%d/%d", tc.name, i, a, b, ac, bc)
			if b != 1 || b >= a || bc > ac {
				t.Errorf("%s allocation gate failed", tc.name)
			}
		}
	}
}

func BenchmarkSQLIPJSON(b *testing.B) {
	for _, tc := range ipJSONCases() {
		b.Run(tc.name, func(b *testing.B) {
			run := func(ip json.Marshaler) func(*testing.B) {
				return func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := ip.MarshalJSON(); err != nil {
							b.Fatal(err)
						}
					}
				}
			}
			b.Run("primary", run(tc.ip))
			b.Run("append", run(tc.candidate()))
		})
	}
}
