package udpnat

import (
	"bytes"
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

// A queued datagram larger than the reader's packet buffer is copied whole
// into a buffer with the headroom the reader asks for, by both waiters,
// not cut to the buffer's size.
func TestConnReadKeepsOversizedDatagram(t *testing.T) {
	t.Parallel()
	payload := make([]byte, 3000)
	for i := range payload {
		payload[i] = byte(i)
	}
	options := N.ReadWaitOptions{BatchSize: 8, MTU: 1500, FrontHeadroom: 32, RearHeadroom: 16}
	reads := map[string]func(c *conn) *buf.Buffer{
		"WaitReadPacket": func(c *conn) *buf.Buffer {
			buffer, _, err := c.WaitReadPacket()
			if err != nil {
				t.Fatal(err)
			}
			return buffer
		},
		"WaitReadPackets": func(c *conn) *buf.Buffer {
			buffers, _, err := c.WaitReadPackets()
			if err != nil || len(buffers) != 2 {
				t.Fatalf("%d buffers, %v", len(buffers), err)
			}
			buffers[0].Release()
			return buffers[1]
		},
	}
	for name, read := range reads {
		c := newTestConn(nil, 8)
		c.InitializeReadWaiter(options)
		queue(c, "small", M.ParseSocksaddr("1.1.1.1:53"))
		c.data <- packet{data: buf.As(payload).ToOwned(), destination: M.ParseSocksaddr("1.1.1.1:53")}
		if name == "WaitReadPacket" {
			read(c).Release()
		}
		buffer := read(c)
		if !bytes.Equal(buffer.Bytes(), payload) {
			t.Errorf("%s: read %d bytes, want the whole %d", name, buffer.Len(), len(payload))
		}
		if buffer.Start() < options.FrontHeadroom || buffer.FreeLen() < options.RearHeadroom {
			t.Errorf("%s: headroom %d front, %d rear", name, buffer.Start(), buffer.FreeLen())
		}
		buffer.Release()
	}
}

// Once the conn is closed, a batch read takes no more of the queued
// packets than the one it may already be returning.
func TestConnBatchReadStopsAtClose(t *testing.T) {
	t.Parallel()
	for range 64 {
		c := newTestConn(nil, 8)
		c.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8})
		for range 4 {
			queue(c, "queued", M.ParseSocksaddr("1.1.1.1:53"))
		}
		c.Close()
		buffers, _, err := c.WaitReadPackets()
		buf.ReleaseMulti(buffers)
		if err == nil && len(buffers) > 1 {
			t.Fatalf("read %d packets after Close", len(buffers))
		}
	}
}

// tooBigBatchWriter fails each batch with err, as a sendmmsg writer reports
// a batch with packets too big for the path.
type tooBigBatchWriter struct {
	plainWriter
	err error
}

func (w tooBigBatchWriter) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	buf.ReleaseMulti(buffers)
	return w.err
}

// A too-big batch of several packets refreshes the mapping, whether some
// of it went out or none did; a single too-big packet, or a batch that
// failed for another reason, doesn't.
func TestConnBatchWriterRefreshesOnPartialSend(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name    string
		packets int
		err     error
		want    int
	}{
		{"mixed batch, one too big", 3, N.ErrPacketTooBig, 1},
		{"every packet too big", 2, N.ErrPacketTooBig, 1},
		{"single too-big packet", 1, N.ErrPacketTooBig, 0},
		{"other error", 2, io.ErrClosedPipe, 0},
	} {
		conn := newTestConn(tooBigBatchWriter{err: c.err}, 1)
		var refreshed int
		conn.refresh = func() { refreshed++ }
		writer, created := conn.CreatePacketBatchWriter()
		if !created {
			t.Fatal("no batch writer")
		}
		buffers := make([]*buf.Buffer, c.packets)
		for i := range buffers {
			buffers[i] = buf.As([]byte("x")).ToOwned()
		}
		if err := writer.WritePacketBatch(buffers, make([]M.Socksaddr, c.packets)); !errors.Is(err, c.err) {
			t.Fatalf("%s: error %v", c.name, err)
		}
		if refreshed != c.want {
			t.Errorf("%s: refreshed %d times, want %d", c.name, refreshed, c.want)
		}
	}
}

// pacingWriter writes a batch a packet at a time, reporting each packet as
// a pacing writer does, and records how many refreshes and caller callbacks
// had happened when each packet went out.
type pacingWriter struct {
	plainWriter
	refreshed *int
	callbacks *int
	seen      [][2]int
}

func (w *pacingWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	return w.WritePacketBatchProgress(buffers, destinations, nil)
}

func (w *pacingWriter) WritePacketBatchProgress(buffers []*buf.Buffer, _ []M.Socksaddr, progress func()) error {
	for _, buffer := range buffers {
		buffer.Release()
		if progress != nil {
			progress()
		}
		w.seen = append(w.seen, [2]int{*w.refreshed, *w.callbacks})
	}
	return nil
}

// Through a pacing writer, the mapping is refreshed and the caller's
// progress callback called after each packet, while the batch is still
// being written.
func TestConnBatchWriterRefreshesOnProgress(t *testing.T) {
	t.Parallel()
	var refreshed, callbacks int
	writer := &pacingWriter{refreshed: &refreshed, callbacks: &callbacks}
	c := newTestConn(writer, 1)
	c.refresh = func() { refreshed++ }
	batchWriter, created := c.CreatePacketBatchWriter()
	if !created {
		t.Fatal("no batch writer")
	}
	progressWriter, ok := batchWriter.(N.PacketBatchProgressWriter)
	if !ok {
		t.Fatal("batch writer doesn't pass progress through")
	}
	buffers := []*buf.Buffer{buf.As([]byte("a")).ToOwned(), buf.As([]byte("b")).ToOwned(), buf.As([]byte("c")).ToOwned()}
	err := progressWriter.WritePacketBatchProgress(buffers, make([]M.Socksaddr, 3), func() { callbacks++ })
	if err != nil {
		t.Fatal(err)
	}
	for i, seen := range writer.seen {
		if seen != [2]int{i + 1, i + 1} {
			t.Fatalf("after packet %d: %d refreshes and %d callbacks, want %d each", i, seen[0], seen[1], i+1)
		}
	}
}

// Once the read deadline has passed, a batch read takes no more of a queued
// burst than the one packet it may already be returning, and the rest stay
// queued for a read after the deadline is rearmed.
func TestConnBatchReadStopsAtDeadline(t *testing.T) {
	t.Parallel()
	const burst = 4
	for range 64 {
		c := newTestConn(nil, 8)
		c.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8})
		for range burst {
			queue(c, "queued", M.ParseSocksaddr("1.1.1.1:53"))
		}
		c.SetReadDeadline(time.Now().Add(-time.Second))
		buffers, _, err := c.WaitReadPackets()
		buf.ReleaseMulti(buffers)
		if err == nil && len(buffers) > 1 {
			t.Fatalf("read %d packets past the deadline", len(buffers))
		}
		if left := len(c.data); left != burst-len(buffers) {
			t.Fatalf("%d packets left queued, want %d", left, burst-len(buffers))
		}
	}
}
