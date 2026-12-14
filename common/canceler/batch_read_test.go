package canceler

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/bufio/deadline"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// batchReadConn hands out queued batches and, like a socket, times out only
// at the read deadline installed on it: with none, a read waits for data.
type batchReadConn struct {
	N.NetPacketConn
	batches  chan int
	access   sync.Mutex
	deadline time.Time
	timeouts int
	options  *N.ReadWaitOptions
	needCopy bool
}

func (c *batchReadConn) initializedOptions() *N.ReadWaitOptions {
	c.access.Lock()
	defer c.access.Unlock()
	return c.options
}

func (c *batchReadConn) timeoutCount() int {
	c.access.Lock()
	defer c.access.Unlock()
	return c.timeouts
}

func newBatchReadConn() *batchReadConn {
	return &batchReadConn{batches: make(chan int, 1)}
}

func (c *batchReadConn) Close() error { return nil }

func (c *batchReadConn) SetReadDeadline(t time.Time) error {
	c.access.Lock()
	c.deadline = t
	c.access.Unlock()
	return nil
}

func (c *batchReadConn) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	buffer.Release()
	return nil
}

func (c *batchReadConn) CreatePacketBatchReadWaiter() (N.PacketBatchReadWaiter, bool) {
	return c, true
}

// InitializeReadWaiter records the options; reads fail until it is called,
// as a syscall waiter's do.
func (c *batchReadConn) InitializeReadWaiter(options N.ReadWaitOptions) bool {
	c.access.Lock()
	defer c.access.Unlock()
	c.options = &options
	return c.needCopy
}

func (c *batchReadConn) WaitReadPacket() (*buf.Buffer, M.Socksaddr, error) {
	buffers, _, err := c.WaitReadPackets()
	if err != nil {
		return nil, M.Socksaddr{}, err
	}
	buf.ReleaseMulti(buffers[1:])
	return buffers[0], M.Socksaddr{}, nil
}

func (c *batchReadConn) WaitReadPackets() ([]*buf.Buffer, []M.Socksaddr, error) {
	c.access.Lock()
	d := c.deadline
	initialized := c.options != nil
	c.access.Unlock()
	if !initialized {
		return nil, nil, os.ErrInvalid
	}
	var expired <-chan time.Time
	if !d.IsZero() {
		expired = time.After(time.Until(d))
	}
	select {
	case n := <-c.batches:
		buffers := make([]*buf.Buffer, n)
		destinations := make([]M.Socksaddr, n)
		for i := range buffers {
			buffers[i] = buf.As([]byte("payload")).ToOwned()
		}
		return buffers, destinations, nil
	case <-expired:
		c.access.Lock()
		c.timeouts++
		c.access.Unlock()
		return nil, nil, os.ErrDeadlineExceeded
	}
}

// waitBatch reads a batch, failing if the read doesn't return in time, as
// one waiting on a socket with no deadline wouldn't.
func waitBatch(t *testing.T, r N.PacketBatchReadWaiter, within time.Duration) (int, error) {
	t.Helper()
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		buffers, _, err := r.WaitReadPackets()
		buf.ReleaseMulti(buffers)
		done <- result{len(buffers), err}
	}()
	select {
	case res := <-done:
		return res.n, res.err
	case <-time.After(within):
		t.Fatal("the batch read didn't return: no read deadline installed?")
		return 0, nil
	}
}

// The timeout wrapper passes batch reads through, installing its read
// deadline for each; a batch read marks the connection active; a timeout
// soon after a write re-arms the read rather than cancelling; and a
// connection idle in both directions is cancelled.
func TestTimeoutPacketConnPassesBatchReads(t *testing.T) {
	t.Parallel()
	const timeout = 100 * time.Millisecond
	under := newBatchReadConn()
	ctx, conn := NewTimeoutPacketConn(context.Background(), under, timeout)
	r, ok := bufio.CreatePacketBatchReadWaiter(conn)
	if !ok {
		t.Fatal("batch read waiter not passed through")
	}
	r.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8})
	before := time.Now()
	under.batches <- 3
	n, err := waitBatch(t, r, time.Second)
	if err != nil || n != 3 {
		t.Fatalf("batch of %d, %v; want 3", n, err)
	}
	if active := conn.(*TimeoutPacketConn).active; active.Before(before) {
		t.Fatal("a batch read didn't mark the connection active")
	}

	// Writes keep the flow active through several read timeouts; the read
	// waits on until data arrives.
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(timeout / 3):
				_ = conn.WritePacket(buf.As([]byte("out")).ToOwned(), M.Socksaddr{})
			}
		}
	}()
	go func() {
		time.Sleep(4 * timeout)
		under.batches <- 1
	}()
	timeouts := under.timeoutCount()
	n, err = waitBatch(t, r, time.Second)
	close(stop)
	if err != nil || n != 1 || ctx.Err() != nil {
		t.Fatalf("a flow active in writes was cut: batch of %d, %v, ctx %v", n, err, ctx.Err())
	}
	// Each timeout re-arms the deadline: about one per timeout, not a
	// spin on a deadline already past.
	if spins := under.timeoutCount() - timeouts; spins > 10 {
		t.Fatalf("%d read timeouts in %v: the deadline isn't re-armed", spins, 4*timeout)
	}

	_, err = waitBatch(t, r, time.Second)
	if err == nil || ctx.Err() == nil {
		t.Fatalf("an idle connection wasn't cancelled: %v", err)
	}
}

// noDeadlineBatchReadConn takes no read deadline, so NewPacketConn gives
// it a timer.
type noDeadlineBatchReadConn struct{ *batchReadConn }

func (*noDeadlineBatchReadConn) SetReadDeadline(time.Time) error { return errors.New("no deadlines") }

// The timer wrapper passes batch reads through, and each batch read
// restarts its timer: a flow reading batches outlives the timeout, and
// expires once they stop.
func TestTimerPacketConnPassesBatchReads(t *testing.T) {
	t.Parallel()
	const timeout = 150 * time.Millisecond
	under := &noDeadlineBatchReadConn{newBatchReadConn()}
	ctx, conn := NewPacketConn(context.Background(), under, timeout)
	if _, isTimer := conn.(*TimerPacketConn); !isTimer {
		t.Fatalf("got %T, want a timer conn", conn)
	}
	r, ok := bufio.CreatePacketBatchReadWaiter(conn)
	if !ok {
		t.Fatal("batch read waiter not passed through")
	}
	r.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8})
	for range 8 {
		time.Sleep(timeout / 3)
		under.batches <- 2
		if n, err := waitBatch(t, r, time.Second); err != nil || n != 2 {
			t.Fatalf("batch of %d, %v; want 2", n, err)
		}
	}
	if ctx.Err() != nil {
		t.Fatal("a flow reading batches expired")
	}
	select {
	case <-ctx.Done():
	case <-time.After(4 * timeout):
		t.Fatal("a flow idle past the timeout didn't expire")
	}
}

// A read waiter, single or batch, isn't resolved beneath a deadline
// wrapper, which enforces the deadline the timeout wrapper installs only
// on reads through it.
func TestTimeoutPacketConnWaitersRespectDeadlineWrapper(t *testing.T) {
	t.Parallel()
	// Each probe gets its own wrappers: one whose deadline is already
	// installed proves nothing about the other.
	probe := func() N.PacketConn {
		inner := deadline.NewPacketConn(newBatchReadConn())
		// Debug builds put a serial-access check, which isn't replaceable,
		// over the deadline wrapper; probe the deadline wrapper itself.
		if serial, ok := inner.(*deadline.SerialPacketConn); ok {
			inner = serial.Upstream().(N.NetPacketConn)
		}
		if replaceable, ok := inner.(N.ReaderWithUpstream); !ok || !replaceable.ReaderReplaceable() {
			t.Fatal("a fresh deadline wrapper isn't replaceable: the probe can't tell")
		}
		_, conn := NewTimeoutPacketConn(context.Background(), inner, time.Minute)
		return conn
	}
	if _, ok := bufio.CreatePacketBatchReadWaiter(probe()); ok {
		t.Error("batch read waiter resolved beneath the deadline wrapper")
	}
	if _, ok := bufio.CreatePacketReadWaiter(probe()); ok {
		t.Error("read waiter resolved beneath the deadline wrapper")
	}
}

// Both wrappers hand the read options to the waiter beneath, which won't
// read until it has them, and return its answer on whether reads need a
// copy.
func TestTimeoutWrappersForwardReadWaitOptions(t *testing.T) {
	t.Parallel()
	options := N.ReadWaitOptions{BatchSize: 16, FrontHeadroom: 40, RearHeadroom: 16, MTU: 1400}
	wrappers := map[string]func(*batchReadConn) N.PacketConn{
		"deadline": func(under *batchReadConn) N.PacketConn {
			_, conn := NewTimeoutPacketConn(context.Background(), under, time.Minute)
			return conn
		},
		"timer": func(under *batchReadConn) N.PacketConn {
			_, conn := NewPacketConn(context.Background(), &noDeadlineBatchReadConn{under}, time.Minute)
			return conn
		},
	}
	for name, wrap := range wrappers {
		for _, needCopy := range []bool{false, true} {
			under := newBatchReadConn()
			under.needCopy = needCopy
			r, ok := bufio.CreatePacketBatchReadWaiter(wrap(under))
			if !ok {
				t.Fatalf("%s: no batch read waiter", name)
			}
			if got := r.InitializeReadWaiter(options); got != needCopy {
				t.Errorf("%s: needCopy %v, want %v", name, got, needCopy)
			}
			if got := under.initializedOptions(); got == nil || *got != options {
				t.Errorf("%s: options beneath %+v, want %+v", name, got, options)
			}
			under.batches <- 1
			if n, err := waitBatch(t, r, time.Second); err != nil || n != 1 {
				t.Errorf("%s: batch of %d, %v", name, n, err)
			}
		}
	}
}
