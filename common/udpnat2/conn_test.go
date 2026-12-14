package udpnat

import (
	"errors"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/pipe"
	"github.com/sagernet/sing/contrab/freelru"
	"github.com/sagernet/sing/contrab/maphash"
)

func TestNatConnPacketBatchReadWaiter(t *testing.T) {
	t.Parallel()

	conn := &natConn{
		writer:       testPacketWriter{},
		packetChan:   make(chan *N.PacketBuffer, 3),
		doneChan:     make(chan struct{}),
		readDeadline: pipe.MakeDeadline(),
	}
	conn.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 2})
	conn.packetChan <- testPacketBuffer("a", M.ParseSocksaddr("1.1.1.1:53"))
	conn.packetChan <- testPacketBuffer("bb", M.ParseSocksaddr("2.2.2.2:53"))
	conn.packetChan <- testPacketBuffer("ccc", M.ParseSocksaddr("3.3.3.3:53"))

	readWaiter, created := conn.CreatePacketBatchReadWaiter()
	if !created {
		t.Fatal("CreatePacketBatchReadWaiter returned false")
	}
	buffers, destinations, err := readWaiter.WaitReadPackets()
	if err != nil {
		t.Fatal(err)
	}
	defer buf.ReleaseMulti(buffers)
	if len(buffers) != 2 {
		t.Fatalf("batch size mismatch: %d", len(buffers))
	}
	if string(buffers[0].Bytes()) != "a" || string(buffers[1].Bytes()) != "bb" {
		t.Fatalf("unexpected buffers: %q %q", buffers[0].Bytes(), buffers[1].Bytes())
	}
	if destinations[0] != M.ParseSocksaddr("1.1.1.1:53") || destinations[1] != M.ParseSocksaddr("2.2.2.2:53") {
		t.Fatalf("unexpected destinations: %v", destinations)
	}
}

func TestNatConnPacketBatchWriterCreator(t *testing.T) {
	t.Parallel()

	writer := &testPacketBatchWriter{}
	cache := common.Must1(freelru.New[netip.AddrPort, *natConn](1, maphash.NewHasher[netip.AddrPort]().Hash32, false))
	conn := &natConn{cache: cache, writer: writer}
	batchWriter, created := conn.CreatePacketBatchWriter()
	if !created {
		t.Fatal("CreatePacketBatchWriter returned false")
	}
	err := batchWriter.WritePacketBatch([]*buf.Buffer{
		buf.As([]byte("a")).ToOwned(),
		buf.As([]byte("bb")).ToOwned(),
	}, []M.Socksaddr{
		M.ParseSocksaddr("1.1.1.1:53"),
		M.ParseSocksaddr("2.2.2.2:53"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if writer.count != 2 {
		t.Fatalf("unexpected write count: %d", writer.count)
	}
}

func testPacketBuffer(data string, destination M.Socksaddr) *N.PacketBuffer {
	packet := N.NewPacketBuffer()
	packet.Buffer = buf.As([]byte(data)).ToOwned()
	packet.Destination = destination
	return packet
}

type testPacketWriter struct{}

func (testPacketWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	buffer.Release()
	return nil
}

type testPacketBatchWriter struct {
	count int
}

func (w *testPacketBatchWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	buffer.Release()
	w.count++
	return nil
}

func (w *testPacketBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	defer buf.ReleaseMulti(buffers)
	w.count += len(buffers)
	return nil
}

// tooBigBatchWriter fails each batch with err, as a sendmmsg writer reports
// a batch with packets too big for the path.
type tooBigBatchWriter struct {
	testPacketWriter
	err error
}

func (w tooBigBatchWriter) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	buf.ReleaseMulti(buffers)
	return w.err
}

// A too-big batch of several packets refreshes the mapping, whether some
// of it went out or none did; a single too-big packet, or a batch that
// failed for another reason, doesn't.
func TestNatConnBatchWriterRefreshesOnPartialSend(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		packets int
		err     error
		want    bool
	}{
		{"mixed batch, one too big", 3, N.ErrPacketTooBig, true},
		{"every packet too big", 2, N.ErrPacketTooBig, true},
		{"single too-big packet", 1, N.ErrPacketTooBig, false},
		{"other error", 2, io.ErrClosedPipe, false},
	} {
		cache := common.Must1(freelru.New[netip.AddrPort, *natConn](1, maphash.NewHasher[netip.AddrPort]().Hash32, false))
		cache.SetLifetime(time.Hour)
		source := M.ParseSocksaddr("10.0.0.1:1000")
		conn := &natConn{cache: cache, writer: tooBigBatchWriter{err: c.err}, localAddr: source}
		cache.Add(source.AddrPort(), conn)
		lifetime := func() time.Time {
			_, expires, _ := cache.PeekWithLifetime(source.AddrPort())
			return expires
		}
		writer, created := conn.CreatePacketBatchWriter()
		if !created {
			t.Fatal("no batch writer")
		}
		before := lifetime()
		time.Sleep(5 * time.Millisecond)
		buffers := make([]*buf.Buffer, c.packets)
		for i := range buffers {
			buffers[i] = buf.As([]byte("x")).ToOwned()
		}
		if err := writer.WritePacketBatch(buffers, make([]M.Socksaddr, c.packets)); !errors.Is(err, c.err) {
			t.Fatalf("%s: error %v", c.name, err)
		}
		if got := lifetime().After(before); got != c.want {
			t.Errorf("%s: refreshed = %v, want %v", c.name, got, c.want)
		}
	}
}
