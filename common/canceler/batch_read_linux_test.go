//go:build linux

package canceler

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
)

// filteringConn filters what it reads and also exposes its UDP socket, as
// a struct embedding one does.
type filteringConn struct{ *net.UDPConn }

func (c *filteringConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	for {
		n, addr, err := c.ReadFromUDPAddrPort(buffer.FreeBytes())
		if err != nil {
			return M.Socksaddr{}, err
		}
		if n > 0 && buffer.FreeBytes()[0] != 'x' {
			buffer.Truncate(n)
			return M.SocksaddrFromNetIP(addr), nil
		}
	}
}

func (c *filteringConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	_, err := c.WriteToUDPAddrPort(buffer.Bytes(), destination.AddrPort())
	return err
}

// The timeout wrappers offer no batch reader over a conn that only exposes
// its socket: recvmmsg would skip its filtering.
func TestTimeoutWrappersNoBatchReaderPastSocketExposingConn(t *testing.T) {
	t.Parallel()
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udpConn.Close()
	_, timeoutConn := NewTimeoutPacketConn(context.Background(), &filteringConn{udpConn}, time.Minute)
	if _, ok := bufio.CreatePacketBatchReadWaiter(timeoutConn); ok {
		t.Error("deadline wrapper: batch reader created past a socket-exposing conn")
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	timerConn := &TimerPacketConn{&filteringConn{udpConn}, New(ctx, cancel, time.Minute)}
	if _, ok := bufio.CreatePacketBatchReadWaiter(timerConn); ok {
		t.Error("timer wrapper: batch reader created past a socket-exposing conn")
	}
}
