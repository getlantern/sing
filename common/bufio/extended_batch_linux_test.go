//go:build linux

package bufio

import (
	"net"
	"testing"
	"time"

	N "github.com/sagernet/sing/common/network"
)

// lifetimeConn wraps a net.PacketConn only to track its lifetime, as
// sing-box's trackedPacketConn does, and says so.
type lifetimeConn struct{ net.PacketConn }

func (c *lifetimeConn) Upstream() any           { return c.PacketConn }
func (c *lifetimeConn) ReaderReplaceable() bool { return true }

// opaqueConn wraps a net.PacketConn without saying its reads may be skipped.
type opaqueConn struct{ net.PacketConn }

func (c *opaqueConn) Upstream() any { return c.PacketConn }

// noBatchReader is a packet reader beneath which there is a UDP socket, but
// which takes no batches itself.
type noBatchReader struct{ N.NetPacketConn }

func (c *noBatchReader) Upstream() any { return c.NetPacketConn }

func udpSocket(t *testing.T) net.PacketConn {
	t.Helper()
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { udp.Close() })
	return udp
}

// An ExtendedPacketConn finds the socket's batch reader beneath a wrapper
// that declares its reads replaceable, but not beneath one that doesn't,
// nor past a packet reader that takes no batches.
func TestExtendedPacketConnFindsBatchReader(t *testing.T) {
	for _, c := range []struct {
		name string
		conn net.PacketConn
		want bool
	}{
		{"replaceable wrapper", &lifetimeConn{NewPacketConn(udpSocket(t))}, true},
		{"opaque wrapper", &opaqueConn{NewPacketConn(udpSocket(t))}, false},
		{"reader without batches", &lifetimeConn{&noBatchReader{NewPacketConn(udpSocket(t))}}, false},
	} {
		conn, ok := NewPacketConn(c.conn).(*ExtendedPacketConn)
		if !ok {
			t.Fatalf("%s: not an ExtendedPacketConn", c.name)
		}
		if _, got := CreatePacketBatchReadWaiter(conn); got != c.want {
			t.Errorf("%s: batch reader found = %v, want %v", c.name, got, c.want)
		}
	}
}

// A batch reader waiting on an idle socket holds no slot buffers.
func TestBatchReadWaiterIdleHoldsNoBuffers(t *testing.T) {
	udp := udpSocket(t)
	waiter, ok := createSyscallPacketBatchReadWaiter(NewPacketConn(udp))
	if !ok {
		t.Fatal("no batch reader")
	}
	w := waiter.(*syscallPacketBatchReadWaiter)
	w.InitializeReadWaiter(N.ReadWaitOptions{})
	udp.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, _, err := w.WaitReadPackets(); err == nil {
		t.Fatal("read on an idle socket returned packets")
	}
	for i, b := range w.buffers {
		if b != nil {
			t.Fatalf("slot %d still holds a buffer while idle", i)
		}
	}
}
