//go:build unix

package metadata

import (
	"net"
	"strconv"
)

// zoneScopeID is the IPv6 scope ID of an address zone: the index of the
// interface it names, or else the zone read as an index, as net resolves a
// zone for its scalar sends; 0 for no zone or one that is neither.
func zoneScopeID(zone string) uint32 {
	return zoneScopeIDWith(zone, interfaceIndex)
}

func zoneScopeIDWith(zone string, interfaceIndex func(name string) (int, bool)) uint32 {
	if zone == "" {
		return 0
	}
	if index, ok := interfaceIndex(zone); ok {
		return uint32(index)
	}
	if id, err := strconv.ParseUint(zone, 10, 32); err == nil {
		return uint32(id)
	}
	return 0
}

func interfaceIndex(name string) (int, bool) {
	ifi, err := net.InterfaceByName(name)
	if err != nil {
		return 0, false
	}
	return ifi.Index, true
}

// scopeIDZone is the zone of an IPv6 scope ID: the index itself, which
// zoneScopeID reads back, rather than an interface name, which would cost
// an interface lookup per packet received.
func scopeIDZone(id uint32) string {
	if id == 0 {
		return ""
	}
	return strconv.FormatUint(uint64(id), 10)
}
