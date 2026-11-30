//go:build linux || darwin

package bufio

import (
	"net"
	"testing"
	"time"

	N "github.com/sagernet/sing/common/network"
)

func heldSlots(w *syscallPacketBatchReadWaiter) int {
	n := 0
	for _, b := range w.buffers {
		if b != nil {
			n++
		}
	}
	return n
}

func batchReader(t *testing.T) (*syscallPacketBatchReadWaiter, net.PacketConn) {
	t.Helper()
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { udp.Close() })
	waiter, ok := createSyscallPacketBatchReadWaiter(NewPacketConn(udp))
	if !ok {
		t.Fatal("no batch reader")
	}
	w := waiter.(*syscallPacketBatchReadWaiter)
	w.InitializeReadWaiter(N.ReadWaitOptions{})
	return w, udp
}

// A batch reader waiting on a socket with nothing to read holds at most
// batchIdleKeep slot buffers, not a whole batch.
func TestBatchReadWaiterIdleHoldsFewBuffers(t *testing.T) {
	w, udp := batchReader(t)
	udp.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, _, err := w.WaitReadPackets(); err == nil {
		t.Fatal("read on an idle socket returned packets")
	}
	if n := heldSlots(w); n > batchIdleKeep {
		t.Fatalf("holds %d slot buffers while idle, want at most %d", n, batchIdleKeep)
	}
}

// After a read of one packet, the next read offers two slots, so a flow
// reading a packet at a time doesn't take a batch of buffers each time.
func TestBatchReadWaiterAdaptsSlots(t *testing.T) {
	w, udp := batchReader(t)
	sender, err := net.Dial("udp", udp.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	sender.Write([]byte("one"))
	udp.SetReadDeadline(time.Now().Add(time.Second))
	buffers, _, err := w.WaitReadPackets()
	if err != nil {
		t.Fatal(err)
	}
	if len(buffers) != 1 || string(buffers[0].Bytes()) != "one" {
		t.Fatalf("read %d packets", len(buffers))
	}
	for _, b := range buffers {
		b.Release()
	}
	if w.slots != 2 {
		t.Fatalf("next read offers %d slots, want 2", w.slots)
	}
	if n := heldSlots(w); n > 2 {
		t.Fatalf("holds %d slot buffers after a one-packet read", n)
	}
}

func TestNextSlotCount(t *testing.T) {
	for _, c := range []struct{ read, limit, want int }{
		{0, 64, 1}, {1, 64, 2}, {10, 64, 20}, {40, 64, 64}, {64, 64, 64}, {3, 4, 4},
	} {
		if got := nextSlotCount(c.read, c.limit); got != c.want {
			t.Errorf("nextSlotCount(%d, %d) = %d, want %d", c.read, c.limit, got, c.want)
		}
	}
}
