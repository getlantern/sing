package udpnat

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const serviceTestTimeout = 5 * time.Second

type serviceTestHandler struct {
	conns chan N.PacketConn
}

func (h *serviceTestHandler) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	h.conns <- conn
}

type discardPacketWriter struct{}

func (discardPacketWriter) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	buffer.Release()
	return nil
}

func newServiceTest() (*Service[int], *serviceTestHandler) {
	handler := &serviceTestHandler{conns: make(chan N.PacketConn, 4)}
	return NewEx[int](60, handler), handler
}

func newServicePacket(data string) *buf.Buffer {
	buffer := buf.NewSize(len(data))
	buffer.WriteString(data)
	return buffer
}

func isReleased(buffer *buf.Buffer) bool {
	return buffer.Cap() == 0
}

func initDiscard(N.PacketConn) N.PacketWriter {
	return discardPacketWriter{}
}

// newPacketWithin sends one packet and fails the test if NewPacketEx is
// still blocked after the timeout, leaving the goroutine behind rather than
// hanging the test.
func newPacketWithin(t *testing.T, s *Service[int], ctx context.Context, buffer *buf.Buffer, destination M.Socksaddr) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.NewPacketEx(ctx, 1, buffer, M.ParseSocksaddr("10.0.0.1:1000"), destination, initDiscard)
	}()
	select {
	case <-done:
	case <-time.After(serviceTestTimeout):
		t.Fatal("NewPacketEx blocked")
	}
}

func waitConn(t *testing.T, handler *serviceTestHandler) N.PacketConn {
	t.Helper()
	select {
	case conn := <-handler.conns:
		return conn
	case <-time.After(serviceTestTimeout):
		t.Fatal("no session")
		return nil
	}
}

func fillQueue(t *testing.T, s *Service[int], handler *serviceTestHandler, destination M.Socksaddr) N.PacketConn {
	t.Helper()
	s.NewPacketEx(context.Background(), 1, newServicePacket("p0"), M.ParseSocksaddr("10.0.0.1:1000"), destination, initDiscard)
	natConn := waitConn(t, handler)
	queueSize := cap(natConn.(*conn).data)
	for i := 1; i < queueSize; i++ {
		s.NewPacketEx(context.Background(), 1, newServicePacket(fmt.Sprint("p", i)), M.ParseSocksaddr("10.0.0.1:1000"), destination, initDiscard)
	}
	if queued := len(natConn.(*conn).data); queued != queueSize {
		t.Fatalf("%d queued, want %d", queued, queueSize)
	}
	return natConn
}

func TestServiceNewPacketReturnsWhenReaderStoppedWithFullQueue(t *testing.T) {
	t.Parallel()
	s, handler := newServiceTest()
	destination := M.ParseSocksaddr("1.1.1.1:53")
	natConn := fillQueue(t, s, handler, destination)
	buffer := newServicePacket("late")
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.NewPacketEx(context.Background(), 1, buffer, M.ParseSocksaddr("10.0.0.1:1000"), destination, initDiscard)
	}()
	// Close only once the send has either finished or blocked: a send that
	// starts after Close takes the closed-session path instead.
	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
	}
	natConn.Close()
	select {
	case <-done:
	case <-time.After(serviceTestTimeout):
		t.Fatal("NewPacketEx blocked after the session closed")
	}
	if !isReleased(buffer) {
		t.Fatal("buffer not released")
	}
}

func TestServiceNewPacketReleasesBufferWhenContextDone(t *testing.T) {
	t.Parallel()
	s, handler := newServiceTest()
	destination := M.ParseSocksaddr("1.1.1.1:53")
	ctx, cancel := context.WithCancel(context.Background())
	s.NewPacketEx(ctx, 1, newServicePacket("first"), M.ParseSocksaddr("10.0.0.1:1000"), destination, initDiscard)
	waitConn(t, handler)
	cancel()
	buffer := newServicePacket("after cancel")
	newPacketWithin(t, s, ctx, buffer, destination)
	if !isReleased(buffer) {
		t.Fatal("buffer not released")
	}
}

func TestServiceNewPacketDropsWhenQueueFull(t *testing.T) {
	t.Parallel()
	s, handler := newServiceTest()
	destination := M.ParseSocksaddr("1.1.1.1:53")
	natConn := fillQueue(t, s, handler, destination)
	defer natConn.Close()
	queueSize := cap(natConn.(*conn).data)
	dropped := make([]*buf.Buffer, 3)
	for i := range dropped {
		dropped[i] = newServicePacket(fmt.Sprint("dropped", i))
		newPacketWithin(t, s, context.Background(), dropped[i], destination)
		if !isReleased(dropped[i]) {
			t.Fatalf("dropped buffer %d not released", i)
		}
	}
	buffer := buf.NewPacket()
	defer buffer.Release()
	for i := range queueSize {
		buffer.Reset()
		_, err := natConn.ReadPacket(buffer)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(buffer.Bytes()), fmt.Sprint("p", i); got != want {
			t.Fatalf("packet %d: %q, want %q", i, got, want)
		}
	}
	after := newServicePacket("after drain")
	newPacketWithin(t, s, context.Background(), after, destination)
	buffer.Reset()
	_, err := natConn.ReadPacket(buffer)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(buffer.Bytes()); got != "after drain" {
		t.Fatalf("packet after drain: %q", got)
	}
}

func TestServiceNewPacketDeliversInOrder(t *testing.T) {
	t.Parallel()
	s, handler := newServiceTest()
	destinations := []M.Socksaddr{
		M.ParseSocksaddr("1.1.1.1:53"),
		M.ParseSocksaddr("[2001:db8::1]:443"),
		M.ParseSocksaddr("example.com:80"),
	}
	const count = 32
	for i := range count {
		newPacketWithin(t, s, context.Background(), newServicePacket(fmt.Sprint("p", i)), destinations[i%len(destinations)])
	}
	natConn := waitConn(t, handler)
	defer natConn.Close()
	buffer := buf.NewPacket()
	defer buffer.Release()
	for i := range count {
		buffer.Reset()
		destination, err := natConn.ReadPacket(buffer)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := string(buffer.Bytes()), fmt.Sprint("p", i); got != want {
			t.Fatalf("packet %d: %q, want %q", i, got, want)
		}
		if destination != destinations[i%len(destinations)] {
			t.Fatalf("packet %d: destination %v, want %v", i, destination, destinations[i%len(destinations)])
		}
	}
}
