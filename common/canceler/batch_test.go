package canceler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type batchConn struct {
	N.PacketConn
	batches int
	err     error
}

func (c *batchConn) Close() error { return nil }

func (c *batchConn) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	c.batches++
	buf.ReleaseMulti(buffers)
	return c.err
}

func one() ([]*buf.Buffer, []M.Socksaddr) {
	b := buf.New()
	b.WriteString("payload")
	return []*buf.Buffer{b}, []M.Socksaddr{{}}
}

// The timeout wrappers pass batch writes through, and a batch written keeps
// the connection active as a packet written does.
func TestTimeoutPacketConnPassesBatches(t *testing.T) {
	under := &batchConn{}
	_, conn := NewTimeoutPacketConn(context.Background(), under, time.Minute)
	w, ok := bufio.CreatePacketBatchWriter(conn)
	if !ok {
		t.Fatal("batch writer not passed through")
	}
	before := time.Now()
	if err := w.WritePacketBatch(one()); err != nil {
		t.Fatal(err)
	}
	if under.batches != 1 {
		t.Fatalf("%d batches beneath, want 1", under.batches)
	}
	if active := conn.(*TimeoutPacketConn).active; active.Before(before) {
		t.Fatal("a batch written didn't mark the connection active")
	}
}

// noDeadlineConn takes no read deadline, so NewPacketConn gives it a timer.
type noDeadlineConn struct{ batchConn }

func (*noDeadlineConn) SetReadDeadline(time.Time) error { return errors.New("no deadlines") }
func (*noDeadlineConn) Close() error                    { return nil }

func TestTimerPacketConnPassesBatches(t *testing.T) {
	nd := &noDeadlineConn{}
	under := &nd.batchConn
	_, conn := NewPacketConn(context.Background(), nd, time.Minute)
	if _, ok := conn.(*TimerPacketConn); !ok {
		t.Fatalf("got %T, want *TimerPacketConn", conn)
	}
	w, ok := bufio.CreatePacketBatchWriter(conn)
	if !ok {
		t.Fatal("batch writer not passed through")
	}
	if err := w.WritePacketBatch(one()); err != nil {
		t.Fatal(err)
	}
	if under.batches != 1 {
		t.Fatalf("%d batches beneath, want 1", under.batches)
	}
}

// Batches written more often than the timeout keep a TimerPacketConn's flow
// alive, as packets written do.
func TestTimerPacketConnBatchesKeepFlowAlive(t *testing.T) {
	nd := &noDeadlineConn{}
	ctx, conn := NewPacketConn(context.Background(), nd, 300*time.Millisecond)
	t.Cleanup(func() { conn.Close() })
	w, ok := bufio.CreatePacketBatchWriter(conn)
	if !ok {
		t.Fatal("batch writer not passed through")
	}
	// Writing for well past the timeout: without the batches refreshing
	// the timer, the flow would time out partway.
	for range 20 {
		if err := w.WritePacketBatch(one()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(60 * time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatal("a flow writing batches timed out")
	}
}

// A batch that failed only for a packet too big for the path counts as
// activity when the writer reports others sent, but not when every packet
// was too big.
func TestTimeoutPacketConnTooBigActivity(t *testing.T) {
	for _, c := range []struct {
		packets int
		err     error
		want    bool
	}{
		{1, N.ErrPacketTooBig, false},
		{2, &N.PartialPacketBatchError{Sent: 0, Err: N.ErrPacketTooBig}, false},
		{2, N.ErrPacketTooBig, false},
		{2, &N.PartialPacketBatchError{Sent: 1, Err: N.ErrPacketTooBig}, true},
	} {
		under := &batchConn{err: c.err}
		_, conn := NewTimeoutPacketConn(context.Background(), under, time.Minute)
		tc := conn.(*TimeoutPacketConn)
		t.Cleanup(func() { conn.Close() })
		w, ok := bufio.CreatePacketBatchWriter(conn)
		if !ok {
			t.Fatal("batch writer not passed through")
		}
		var bufs []*buf.Buffer
		var dests []M.Socksaddr
		for range c.packets {
			b := buf.New()
			b.WriteString("x")
			bufs = append(bufs, b)
			dests = append(dests, M.Socksaddr{})
		}
		w.WritePacketBatch(bufs, dests)
		if got := !tc.active.IsZero(); got != c.want {
			t.Errorf("%d packets, %v: active = %v, want %v", c.packets, c.err, got, c.want)
		}
	}
}

// progressConn takes batches slowly, reporting each packet as it goes and
// recording the conn's activity right after each report.
type progressConn struct {
	batchConn
	gap  time.Duration
	conn *TimeoutPacketConn
	seen []time.Time
}

func (c *progressConn) WritePacketBatchProgress(buffers []*buf.Buffer, _ []M.Socksaddr, progress func()) error {
	for _, b := range buffers {
		time.Sleep(c.gap)
		b.Release()
		progress()
		c.conn.access.RLock()
		c.seen = append(c.seen, c.conn.active)
		c.conn.access.RUnlock()
	}
	return nil
}

// A batch writer that reports each packet keeps the connection active
// through a batch longer than the timeout, as packets written one by one
// would.
func TestTimeoutPacketConnBatchProgress(t *testing.T) {
	under := &progressConn{gap: 2 * time.Millisecond}
	_, conn := NewTimeoutPacketConn(context.Background(), under, time.Minute)
	under.conn = conn.(*TimeoutPacketConn)
	t.Cleanup(func() { conn.Close() })
	w, ok := bufio.CreatePacketBatchWriter(conn)
	if !ok {
		t.Fatal("batch writer not passed through")
	}
	var bufs []*buf.Buffer
	var dests []M.Socksaddr
	for range 4 {
		b := buf.New()
		b.WriteString("x")
		bufs = append(bufs, b)
		dests = append(dests, M.Socksaddr{})
	}
	if err := w.WritePacketBatch(bufs, dests); err != nil {
		t.Fatal(err)
	}
	for i, at := range under.seen {
		if at.IsZero() || i > 0 && !at.After(under.seen[i-1]) {
			t.Fatalf("activity wasn't marked after packet %d: %v", i, under.seen)
		}
	}
}
