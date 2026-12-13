//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package metadata

import (
	"net"
	"strconv"
)

// zoneScopeID is the IPv6 scope ID of an address zone, numeric or an
// interface name, as net does when it builds a sockaddr; 0 for none or an
// unknown interface.
func zoneScopeID(zone string) uint32 {
	if zone == "" {
		return 0
	}
	if id, err := strconv.ParseUint(zone, 10, 32); err == nil {
		return uint32(id)
	}
	if ifi, err := net.InterfaceByName(zone); err == nil {
		return uint32(ifi.Index)
	}
	return 0
}
