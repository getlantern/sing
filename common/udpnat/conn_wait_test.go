package udpnat

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/pipe"
)

func newTestConn(source N.PacketWriter, queue int) *conn {
	c := &conn{
		data:         make(chan packet, queue),
		source:       source,
		readDeadline: pipe.MakeDeadline(),
		refresh:      func() {},
	}
	c.ctx, c.cancel = context.WithCancelCause(context.Background())
	return c
}

func queue(c *conn, data string, destination M.Socksaddr) {
	c.data <- packet{data: buf.As([]byte(data)).ToOwned(), destination: destination}
}

func TestConnBatchReadKeepsOrderAndDestinations(t *testing.T) {
	t.Parallel()
	c := newTestConn(nil, 8)
	c.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 3})
	want := []struct {
		data        string
		destination M.Socksaddr
	}{
		{"a", M.ParseSocksaddr("1.1.1.1:53")},
		{"bb", M.ParseSocksaddr("[2001:db8::1]:443")},
		{"ccc", M.ParseSocksaddr("example.com:80")},
		{"dddd", M.ParseSocksaddr("1.1.1.1:53")},
	}
	for _, p := range want {
		queue(c, p.data, p.destination)
	}
	readWaiter, created := c.CreatePacketBatchReadWaiter()
	if !created {
		t.Fatal("no batch read waiter")
	}
	var got []string
	var destinations []M.Socksaddr
	var batches []int
	for len(got) < len(want) {
		buffers, batchDestinations, err := readWaiter.WaitReadPackets()
		if err != nil {
			t.Fatal(err)
		}
		if len(buffers) != len(batchDestinations) {
			t.Fatalf("%d buffers, %d destinations", len(buffers), len(batchDestinations))
		}
		batches = append(batches, len(buffers))
		for i, buffer := range buffers {
			got = append(got, string(buffer.Bytes()))
			destinations = append(destinations, batchDestinations[i])
		}
		buf.ReleaseMulti(buffers)
	}
	if len(batches) != 2 || batches[0] != 3 || batches[1] != 1 {
		t.Fatalf("batches %v, want [3 1]", batches)
	}
	for i, p := range want {
		if got[i] != p.data || destinations[i] != p.destination {
			t.Fatalf("packet %d: %q to %v, want %q to %v", i, got[i], destinations[i], p.data, p.destination)
		}
	}
}

func TestConnBatchReadCopiesForHeadroom(t *testing.T) {
	t.Parallel()
	c := newTestConn(nil, 8)
	c.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8, FrontHeadroom: 32, RearHeadroom: 16})
	queue(c, "one", M.ParseSocksaddr("1.1.1.1:53"))
	queue(c, "two", M.ParseSocksaddr("1.1.1.1:53"))
	buffers, _, err := c.WaitReadPackets()
	if err != nil {
		t.Fatal(err)
	}
	defer buf.ReleaseMulti(buffers)
	if len(buffers) != 2 {
		t.Fatalf("%d buffers, want 2", len(buffers))
	}
	for i, buffer := range buffers {
		if buffer.Start() < 32 {
			t.Fatalf("buffer %d: front headroom %d, want 32", i, buffer.Start())
		}
		if string(buffer.Bytes()) != []string{"one", "two"}[i] {
			t.Fatalf("buffer %d: %q", i, buffer.Bytes())
		}
	}
}

func TestConnBatchReadClosedAndDeadline(t *testing.T) {
	t.Parallel()
	c := newTestConn(nil, 8)
	c.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8})
	c.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	if _, _, err := c.WaitReadPackets(); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("deadline: %v", err)
	}
	c.SetReadDeadline(time.Time{})
	done := make(chan error, 1)
	go func() {
		_, _, err := c.WaitReadPackets()
		done <- err
	}()
	time.Sleep(10 * time.Millisecond)
	c.Close()
	select {
	case err := <-done:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("closed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WaitReadPackets didn't return on Close")
	}
}

type recordingBatchWriter struct {
	packets      []string
	destinations []M.Socksaddr
	batches      int
	err          error
}

func (w *recordingBatchWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	defer buffer.Release()
	w.packets = append(w.packets, string(buffer.Bytes()))
	w.destinations = append(w.destinations, destination)
	return w.err
}

func (w *recordingBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	defer buf.ReleaseMulti(buffers)
	w.batches++
	for i, buffer := range buffers {
		w.packets = append(w.packets, string(buffer.Bytes()))
		w.destinations = append(w.destinations, destinations[i])
	}
	return w.err
}

type plainWriter struct{}

func (plainWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	buffer.Release()
	return nil
}

func TestConnBatchWriterRefreshesOnSuccess(t *testing.T) {
	t.Parallel()
	writer := &recordingBatchWriter{}
	c := newTestConn(writer, 1)
	var refreshed int
	c.refresh = func() { refreshed++ }
	batchWriter, created := bufio.CreatePacketBatchWriter(c)
	if !created {
		t.Fatal("no batch writer over a batch-capable source")
	}
	destinations := []M.Socksaddr{M.ParseSocksaddr("1.1.1.1:53"), M.ParseSocksaddr("[::1]:443")}
	err := batchWriter.WritePacketBatch([]*buf.Buffer{buf.As([]byte("a")).ToOwned(), buf.As([]byte("b")).ToOwned()}, destinations)
	if err != nil {
		t.Fatal(err)
	}
	if writer.batches != 1 || len(writer.packets) != 2 || writer.packets[0] != "a" || writer.packets[1] != "b" {
		t.Fatalf("written %v in %d batches", writer.packets, writer.batches)
	}
	if writer.destinations[0] != destinations[0] || writer.destinations[1] != destinations[1] {
		t.Fatalf("destinations %v", writer.destinations)
	}
	if refreshed != 1 {
		t.Fatalf("refreshed %d times, want 1", refreshed)
	}
	writer.err = errors.New("write failed")
	err = batchWriter.WritePacketBatch([]*buf.Buffer{buf.As([]byte("c")).ToOwned()}, destinations[:1])
	if err == nil {
		t.Fatal("error not returned")
	}
	if refreshed != 1 {
		t.Fatal("a failed batch refreshed the mapping")
	}
	if upstream := batchWriter.(interface{ Upstream() any }).Upstream(); upstream != c {
		t.Fatal("batch writer's upstream isn't the conn")
	}
}

func TestConnNoBatchWriterOverPlainSource(t *testing.T) {
	t.Parallel()
	c := newTestConn(plainWriter{}, 1)
	if _, created := c.CreatePacketBatchWriter(); created {
		t.Fatal("batch writer created over a source without one")
	}
}

type testHandler struct {
	conns chan N.PacketConn
}

func (h *testHandler) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h.conns <- conn
	<-ctx.Done()
}

// TestServiceBatchReadPerKey checks packets for two keys reach their own
// conns, in order, through the batch reader.
func TestServiceBatchReadPerKey(t *testing.T) {
	t.Parallel()
	handler := &testHandler{conns: make(chan N.PacketConn, 2)}
	s := NewEx[uint64](60, handler)
	ctx := t.Context()
	source := M.ParseSocksaddr("10.0.0.1:1000")
	writers := map[uint64]*recordingBatchWriter{1: {}, 2: {}}
	for i := range 6 {
		key := uint64(i%2 + 1)
		s.NewPacketEx(ctx, key, buf.As([]byte{byte(key), byte(i)}).ToOwned(), source, M.ParseSocksaddr("1.1.1.1:53"), func(N.PacketConn) N.PacketWriter {
			return writers[key]
		})
	}
	for range 2 {
		c := <-handler.conns
		readWaiter, created := bufio.CreatePacketBatchReadWaiter(c)
		if !created {
			t.Fatal("no batch read waiter")
		}
		readWaiter.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 64})
		buffers, _, err := readWaiter.WaitReadPackets()
		if err != nil {
			t.Fatal(err)
		}
		if len(buffers) != 3 {
			t.Fatalf("%d packets, want 3", len(buffers))
		}
		key := buffers[0].Byte(0)
		for i, buffer := range buffers {
			if buffer.Byte(0) != key || int(buffer.Byte(1)) != int(key)-1+2*i {
				t.Fatalf("packet %d of key %d: %v", i, key, buffer.Bytes())
			}
		}
		buf.ReleaseMulti(buffers)
	}
}
