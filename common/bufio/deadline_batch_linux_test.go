package bufio_test

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/bufio/deadline"
	N "github.com/sagernet/sing/common/network"
)

// lifetimeConn wraps a conn only to track its lifetime, and says its reads
// may be skipped.
type lifetimeConn struct{ net.PacketConn }

func (c *lifetimeConn) Upstream() any           { return c.PacketConn }
func (c *lifetimeConn) ReaderReplaceable() bool { return true }

// No batch reader is found beneath a deadline wrapper, which is replaceable
// only until a deadline is set, directly or through ExtendedPacketConn; a
// read through it then times out at a deadline set after the probe.
func TestNoBatchReaderBeneathDeadlineWrapper(t *testing.T) {
	t.Parallel()
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	conn := deadline.NewPacketConn(bufio.NewPacketConn(udp))
	if _, ok := bufio.CreatePacketBatchReadWaiter(conn); ok {
		t.Error("batch reader found beneath the deadline wrapper")
	}
	dialed, err := net.DialUDP("udp", nil, udp.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer dialed.Close()
	if _, ok := bufio.CreateConnectedPacketBatchReadWaiter(deadline.NewPacketConn(bufio.NewPacketConn(dialed))); ok {
		t.Error("connected batch reader found beneath the deadline wrapper")
	}
	extended := bufio.NewPacketConn(&lifetimeConn{conn}).(N.PacketReader)
	if _, ok := bufio.CreatePacketBatchReadWaiter(extended); ok {
		t.Error("batch reader found beneath the deadline wrapper through ExtendedPacketConn")
	}
	if err := conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		buffer := buf.NewPacket()
		defer buffer.Release()
		_, err := conn.ReadPacket(buffer)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("idle read returned %v, want the deadline", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("idle read didn't time out")
	}
}
