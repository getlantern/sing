//go:build unix

package metadata

import (
	"testing"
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
