//go:build linux

package udpnat

import (
	"net"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

// rewritingWriter rewrites what it writes back to the source and also
// exposes its UDP socket, as a struct embedding one does.
type rewritingWriter struct{ *net.UDPConn }

func (w *rewritingWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	_, err := w.WriteToUDPAddrPort(append([]byte("rewritten "), buffer.Bytes()...), destination.AddrPort())
	return err
}

// The NAT conn offers no batch writer over a source writer that only
// exposes its socket: sendmmsg would skip its rewriting.
func TestConnNoBatchWriterPastSocketExposingSource(t *testing.T) {
	t.Parallel()
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udpConn.Close()
	c := newTestConn(&rewritingWriter{udpConn}, 1)
	if _, created := c.CreatePacketBatchWriter(); created {
		t.Fatal("batch writer created past a socket-exposing source writer")
	}
}
