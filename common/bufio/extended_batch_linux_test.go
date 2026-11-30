//go:build linux

package bufio

import (
	"net"
	"testing"
)

// lifetimeConn wraps a net.PacketConn only to track its lifetime, as
// sing-box's trackedPacketConn does.
type lifetimeConn struct{ net.PacketConn }

func (c *lifetimeConn) Upstream() any { return c.PacketConn }

// An ExtendedPacketConn over a wrapper of a UDP socket finds the socket's
// batch reader beneath the wrapper.
func TestExtendedPacketConnFindsBatchReader(t *testing.T) {
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	conn := NewPacketConn(&lifetimeConn{NewPacketConn(udp)})
	if _, ok := conn.(*ExtendedPacketConn); !ok {
		t.Fatalf("got %T, want *ExtendedPacketConn", conn)
	}
	if _, ok := CreatePacketBatchReadWaiter(conn); !ok {
		t.Fatal("no batch reader found beneath the wrapper")
	}
}
