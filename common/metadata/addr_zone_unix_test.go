//go:build unix

package metadata

import (
	"net/netip"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

// A zone resolves as the interface it names first, and as an index only
// when no interface has that name, as net resolves it.
func TestZoneScopeIDPrefersInterfaceName(t *testing.T) {
	saved := interfaceIndex
	t.Cleanup(func() { interfaceIndex = saved })
	interfaceIndex = func(name string) (int, bool) {
		switch name {
		case "eth0":
			return 2, true
		case "7":
			return 3, true
		}
		return 0, false
	}
	for zone, want := range map[string]uint32{
		"":     0,
		"eth0": 2,
		"7":    3, // an interface named 7, not index 7
		"9":    9,
		"nope": 0,
	} {
		if got := zoneScopeID(zone); got != want {
			t.Errorf("zone %q: scope ID %d, want %d", zone, got, want)
		}
	}
}

// A scoped IPv6 sockaddr decodes with its scope as the zone, raw or typed,
// and encodes back to the same scope; an unscoped one has no zone.
func TestSockaddrDecodeKeepsScope(t *testing.T) {
	saved := interfaceIndex
	t.Cleanup(func() { interfaceIndex = saved })
	interfaceIndex = func(string) (int, bool) { return 0, false }
	for _, scope := range []uint32{0, 5} {
		var raw unix.RawSockaddrAny
		sa6 := (*unix.RawSockaddrInet6)(unsafe.Pointer(&raw))
		sa6.Family = unix.AF_INET6
		sa6.Addr = netip.MustParseAddr("fe80::1").As16()
		sa6.Scope_id = scope
		addrPort := AddrPortFromRawSockaddr(&raw.Addr)
		if got := zoneScopeID(addrPort.Addr().Zone()); got != scope {
			t.Errorf("raw scope %d: decoded zone %q", scope, addrPort.Addr().Zone())
		}
		if got := SocksaddrFromRawSockaddrAny(&raw).AddrPort().Addr().Zone(); got != addrPort.Addr().Zone() {
			t.Errorf("raw scope %d: Socksaddr zone %q", scope, got)
		}
		var back unix.RawSockaddrAny
		AddrPortToRawSockaddrAny(&back, addrPort, false)
		if got := (*unix.RawSockaddrInet6)(unsafe.Pointer(&back)).Scope_id; got != scope {
			t.Errorf("raw scope %d: re-encoded scope %d", scope, got)
		}

		typed := AddrPortFromSockaddr(&unix.SockaddrInet6{Addr: sa6.Addr, ZoneId: scope})
		if typed != netip.AddrPortFrom(addrPort.Addr(), 0) {
			t.Errorf("typed zone %d: decoded %v", scope, typed)
		}
		if got := AddrPortToSockaddr(typed).(*unix.SockaddrInet6).ZoneId; got != scope {
			t.Errorf("typed zone %d: re-encoded zone %d", scope, got)
		}
	}
}
