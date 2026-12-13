package canceler

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// batchReadConn hands out queued batches, and times out when it has none,
// as a socket with a read deadline does.
type batchReadConn struct {
	N.PacketConn
	batches  chan int
	deadline bool
}

func (c *batchReadConn) Close() error                    { return nil }
func (c *batchReadConn) SetReadDeadline(time.Time) error { c.deadline = true; return nil }

func (c *batchReadConn) CreatePacketBatchReadWaiter() (N.PacketBatchReadWaiter, bool) {
	return c, true
}

func (c *batchReadConn) InitializeReadWaiter(N.ReadWaitOptions) bool { return false }

func (c *batchReadConn) WaitReadPackets() ([]*buf.Buffer, []M.Socksaddr, error) {
	select {
	case n := <-c.batches:
		buffers := make([]*buf.Buffer, n)
		destinations := make([]M.Socksaddr, n)
		for i := range buffers {
			buffers[i] = buf.As([]byte("payload")).ToOwned()
		}
		return buffers, destinations, nil
	case <-time.After(20 * time.Millisecond):
		return nil, nil, os.ErrDeadlineExceeded
	}
}

// The timeout wrapper passes batch reads through, a batch read keeps the
// connection active, and an idle connection is cancelled.
func TestTimeoutPacketConnPassesBatchReads(t *testing.T) {
	t.Parallel()
	under := &batchReadConn{batches: make(chan int, 1)}
	ctx, conn := NewTimeoutPacketConn(context.Background(), under, 100*time.Millisecond)
	r, ok := bufio.CreatePacketBatchReadWaiter(conn)
	if !ok {
		t.Fatal("batch read waiter not passed through")
	}
	r.InitializeReadWaiter(N.ReadWaitOptions{BatchSize: 8})
	before := time.Now()
	under.batches <- 3
	buffers, destinations, err := r.WaitReadPackets()
	if err != nil {
		t.Fatal(err)
	}
	buf.ReleaseMulti(buffers)
	if len(buffers) != 3 || len(destinations) != 3 {
		t.Fatalf("batch of %d, want 3", len(buffers))
	}
	if active := conn.(*TimeoutPacketConn).active; active.Before(before) {
		t.Fatal("a batch read didn't mark the connection active")
	}
	_, _, err = r.WaitReadPackets()
	if err == nil || ctx.Err() == nil {
		t.Fatalf("an idle connection wasn't cancelled: %v", err)
	}
}

// noDeadlineBatchReadConn takes no read deadline, so NewPacketConn gives
// it a timer.
type noDeadlineBatchReadConn struct{ batchReadConn }

func (*noDeadlineBatchReadConn) SetReadDeadline(time.Time) error { return errors.New("no deadlines") }

func TestTimerPacketConnPassesBatchReads(t *testing.T) {
	t.Parallel()
	under := &noDeadlineBatchReadConn{batchReadConn{batches: make(chan int, 1)}}
	_, conn := NewPacketConn(context.Background(), under, time.Minute)
	if _, isTimer := conn.(*TimerPacketConn); !isTimer {
		t.Fatalf("got %T, want a timer conn", conn)
	}
	r, ok := bufio.CreatePacketBatchReadWaiter(conn)
	if !ok {
		t.Fatal("batch read waiter not passed through")
	}
	under.batches <- 2
	buffers, _, err := r.WaitReadPackets()
	if err != nil {
		t.Fatal(err)
	}
	buf.ReleaseMulti(buffers)
	if len(buffers) != 2 {
		t.Fatalf("batch of %d, want 2", len(buffers))
	}
}
