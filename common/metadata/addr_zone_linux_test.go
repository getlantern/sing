package metadata

import (
	"net"
	"net/netip"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// A scoped IPv6 address keeps its zone as the scope ID of the sockaddr it
// encodes to, by number or interface name, as net's scalar sends do.
func TestAddrPortToRawSockaddrKeepsZone(t *testing.T) {
	lo, err := net.InterfaceByName("lo")
	if err != nil {
		t.Skip("no lo interface")
	}
	for _, c := range []struct {
		addr string
		want uint32
	}{
		{"[fe80::1%7]:53", 7},
		{"[fe80::1%lo]:53", uint32(lo.Index)},
		{"[fe80::1]:53", 0},
		{"[2001:db8::1]:443", 0},
	} {
		name := new(unix.RawSockaddrAny)
		AddrPortToRawSockaddrAny(name, netip.MustParseAddrPort(c.addr), false)
		sa := (*unix.RawSockaddrInet6)(unsafe.Pointer(name))
		if sa.Scope_id != c.want {
			t.Errorf("%s: scope ID %d, want %d", c.addr, sa.Scope_id, c.want)
		}
		if back := AddrPortFromRawSockaddr(&name.Addr); back.Addr().WithZone("") != netip.MustParseAddrPort(c.addr).Addr().WithZone("") {
			t.Errorf("%s: round trip %v", c.addr, back)
		}
	}
}

// The batch writers encode a destination from Socksaddr.AddrPort, which
// keeps the zone.
func TestSocksaddrAddrPortKeepsZone(t *testing.T) {
	if zone := ParseSocksaddr("[fe80::1%lo]:53").AddrPort().Addr().Zone(); zone != "lo" {
		t.Fatalf("zone %q, want lo", zone)
	}
}
