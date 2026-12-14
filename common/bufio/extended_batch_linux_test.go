//go:build linux

package bufio

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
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

// readerSplitConn sends reads to one layer, a reader that takes no batches,
// and everything else to another, a UDP socket: UpstreamReader decides.
type readerSplitConn struct {
	net.PacketConn
	reader N.PacketReader
}

func (c *readerSplitConn) Upstream() any           { return c.PacketConn }
func (c *readerSplitConn) UpstreamReader() any     { return c.reader }
func (c *readerSplitConn) ReaderReplaceable() bool { return true }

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
		{"upstream reader decides", &readerSplitConn{PacketConn: NewPacketConn(udpSocket(t)), reader: &noBatchReader{NewPacketConn(udpSocket(t))}}, false},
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

func (c *lifetimeConn) WriterReplaceable() bool { return true }

// noBatchWriter is a packet writer beneath which there is a UDP socket, but
// which takes no batches itself.
type noBatchWriter struct{ N.NetPacketConn }

func (c *noBatchWriter) Upstream() any { return c.NetPacketConn }

// writerSplitConn sends writes to one layer, a writer that takes no
// batches, and everything else to a UDP socket: UpstreamWriter decides.
type writerSplitConn struct {
	net.PacketConn
	writer N.PacketWriter
}

func (c *writerSplitConn) Upstream() any           { return c.PacketConn }
func (c *writerSplitConn) UpstreamWriter() any     { return c.writer }
func (c *writerSplitConn) WriterReplaceable() bool { return true }

// An ExtendedPacketConn finds the socket's batch writer beneath a wrapper
// that declares its writes replaceable, but not beneath one that doesn't,
// nor past a packet writer that takes no batches; and the writer it finds
// sends what it is given.
func TestExtendedPacketConnFindsBatchWriter(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		conn net.PacketConn
		want bool
	}{
		{"replaceable wrapper", &lifetimeConn{NewPacketConn(udpSocket(t))}, true},
		{"opaque wrapper", &opaqueConn{NewPacketConn(udpSocket(t))}, false},
		{"writer without batches", &lifetimeConn{&noBatchWriter{NewPacketConn(udpSocket(t))}}, false},
		{"upstream writer decides", &writerSplitConn{PacketConn: NewPacketConn(udpSocket(t)), writer: &noBatchWriter{NewPacketConn(udpSocket(t))}}, false},
	} {
		conn, ok := NewPacketConn(c.conn).(*ExtendedPacketConn)
		if !ok {
			t.Fatalf("%s: not an ExtendedPacketConn", c.name)
		}
		if _, got := CreatePacketBatchWriter(conn); got != c.want {
			t.Errorf("%s: batch writer found = %v, want %v", c.name, got, c.want)
		}
	}

	receiver := udpSocket(t)
	conn := NewPacketConn(&lifetimeConn{NewPacketConn(udpSocket(t))}).(*ExtendedPacketConn)
	writer, ok := CreatePacketBatchWriter(conn)
	if !ok {
		t.Fatal("no batch writer")
	}
	destination := M.SocksaddrFromNet(receiver.LocalAddr())
	payloads := []string{"one", "two", "three"}
	buffers := make([]*buf.Buffer, len(payloads))
	destinations := make([]M.Socksaddr, len(payloads))
	for i, p := range payloads {
		buffers[i] = buf.As([]byte(p)).ToOwned()
		destinations[i] = destination
	}
	if err := writer.WritePacketBatch(buffers, destinations); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 64)
	for _, want := range payloads {
		_ = receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, _, err := receiver.ReadFrom(b)
		if err != nil {
			t.Fatal(err)
		}
		if string(b[:n]) != want {
			t.Fatalf("read %q, want %q", b[:n], want)
		}
	}
}

// rewritingConn is a packet conn that rewrites what it writes and filters
// what it reads, and also exposes its UDP socket, as a struct embedding one
// does.
type rewritingConn struct{ *net.UDPConn }

func (c *rewritingConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	panic("unused")
}

func (c *rewritingConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	_, err := c.WriteToUDPAddrPort(append([]byte("rewritten "), buffer.Bytes()...), destination.AddrPort())
	return err
}

func rawUDPSocket(t *testing.T) *net.UDPConn {
	t.Helper()
	return udpSocket(t).(*net.UDPConn)
}

// A packet conn that exposes its socket but doesn't offer batches itself
// isn't bypassed by recvmmsg or sendmmsg beneath a replaceable wrapper, and
// a replaceable wrapper straight over a UDP socket reaches both.
func TestExtendedPacketConnBatchesOnlyPlainSockets(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		conn net.PacketConn
		want bool
	}{
		{"socket-exposing conn", &lifetimeConn{&rewritingConn{rawUDPSocket(t)}}, false},
		{"raw socket", &lifetimeConn{rawUDPSocket(t)}, true},
	} {
		conn, ok := NewPacketConn(c.conn).(*ExtendedPacketConn)
		if !ok {
			t.Fatalf("%s: not an ExtendedPacketConn", c.name)
		}
		if _, got := CreatePacketBatchWriter(conn); got != c.want {
			t.Errorf("%s: batch writer found = %v, want %v", c.name, got, c.want)
		}
		if _, got := CreatePacketBatchReadWaiter(conn); got != c.want {
			t.Errorf("%s: batch reader found = %v, want %v", c.name, got, c.want)
		}
	}
}

// The generic batch creators don't take recvmmsg or sendmmsg past a conn
// that only exposes its socket, but still find them on the socket and its
// adapter, and past a wrapper that declares its packets replaceable.
func TestBatchCreatorsUseOnlyPlainSockets(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		conn any
		want bool
	}{
		{"socket-exposing conn", &rewritingConn{rawUDPSocket(t)}, false},
		{"socket adapter", NewPacketConn(rawUDPSocket(t)), true},
		{"replaceable wrapper over a raw socket", &lifetimeConn{rawUDPSocket(t)}, true},
	} {
		if _, got := createSyscallPacketBatchWriter(c.conn); got != c.want {
			t.Errorf("%s: sendmmsg writer = %v, want %v", c.name, got, c.want)
		}
		if _, got := createSyscallPacketBatchReadWaiter(c.conn); got != c.want {
			t.Errorf("%s: recvmmsg reader = %v, want %v", c.name, got, c.want)
		}
		if writer, ok := c.conn.(N.PacketWriter); ok && c.name == "socket-exposing conn" {
			if _, got := CreatePacketBatchWriter(writer); got {
				t.Errorf("%s: CreatePacketBatchWriter bypassed its writes", c.name)
			}
			if _, got := CreatePacketBatchReadWaiter(c.conn.(N.PacketReader)); got {
				t.Errorf("%s: CreatePacketBatchReadWaiter bypassed its reads", c.name)
			}
		}
	}
}

// recordingWriter records what it is given to write.
type recordingWriter struct {
	payloads     []string
	destinations []M.Socksaddr
}

func (w *recordingWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	w.payloads = append(w.payloads, string(buffer.Bytes()))
	w.destinations = append(w.destinations, destination)
	return nil
}

// A batch with a destination that carries an IPv6 zone goes out through the
// scalar writer, whole and in order, with the zone intact; a batch without
// one goes out through sendmmsg.
func TestSyscallBatchWriterSendsScopedThroughScalar(t *testing.T) {
	t.Parallel()
	receiver := udpSocket(t)
	writer, ok := createSyscallPacketBatchWriter(NewPacketConn(rawUDPSocket(t)))
	if !ok {
		t.Fatal("no sendmmsg writer")
	}
	batch := writer.(*syscallPacketBatchWriter)
	scalar := &recordingWriter{}
	batch.scalar = scalar
	plain := M.SocksaddrFromNet(receiver.LocalAddr())
	scoped := M.ParseSocksaddr("[fe80::1%lo]:53")
	payloads := []string{"one", "two", "three"}
	buffers := func() []*buf.Buffer {
		out := make([]*buf.Buffer, len(payloads))
		for i, p := range payloads {
			out[i] = buf.As([]byte(p)).ToOwned()
		}
		return out
	}

	if err := writer.WritePacketBatch(buffers(), []M.Socksaddr{plain, scoped, plain}); err != nil {
		t.Fatal(err)
	}
	if len(scalar.payloads) != 3 || scalar.payloads[0] != "one" || scalar.payloads[1] != "two" || scalar.payloads[2] != "three" {
		t.Fatalf("scalar writer got %q", scalar.payloads)
	}
	if zone := scalar.destinations[1].Addr.Zone(); zone != "lo" {
		t.Fatalf("scoped destination reached the scalar writer with zone %q", zone)
	}

	if err := writer.WritePacketBatch(buffers(), []M.Socksaddr{plain, plain, plain}); err != nil {
		t.Fatal(err)
	}
	if len(scalar.payloads) != 3 {
		t.Fatal("an unscoped batch went through the scalar writer")
	}
	b := make([]byte, 64)
	for _, want := range payloads {
		_ = receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, _, err := receiver.ReadFrom(b)
		if err != nil || string(b[:n]) != want {
			t.Fatalf("receiver read %q, %v; want %q", b[:n], err, want)
		}
	}
}

// Over a real socket, a batch to a scoped IPv6 loopback destination is
// delivered as the scalar path delivers it.
func TestSyscallBatchWriterDeliversScoped(t *testing.T) {
	t.Parallel()
	receiver, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skip("no IPv6 loopback")
	}
	defer receiver.Close()
	sender, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	writer, ok := createSyscallPacketBatchWriter(NewPacketConn(sender))
	if !ok {
		t.Fatal("no sendmmsg writer")
	}
	port := receiver.LocalAddr().(*net.UDPAddr).Port
	destination := M.ParseSocksaddr(net.JoinHostPort("::1%lo", strconv.Itoa(port)))
	if err := writer.WritePacketBatch([]*buf.Buffer{buf.As([]byte("a")).ToOwned(), buf.As([]byte("b")).ToOwned()}, []M.Socksaddr{destination, destination}); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 16)
	for _, want := range []string{"a", "b"} {
		_ = receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, _, err := receiver.ReadFrom(b)
		if err != nil || string(b[:n]) != want {
			t.Fatalf("read %q, %v; want %q", b[:n], err, want)
		}
	}
}
