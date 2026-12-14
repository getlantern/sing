package canceler

import (
	"context"
	"time"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type PacketConn interface {
	N.PacketConn
	Timeout() time.Duration
	SetTimeout(timeout time.Duration) bool
}

type TimerPacketConn struct {
	N.PacketConn
	instance *Instance
}

func NewPacketConn(ctx context.Context, conn N.PacketConn, timeout time.Duration) (context.Context, N.PacketConn) {
	if timeoutConn, isTimeoutConn := common.Cast[PacketConn](conn); isTimeoutConn {
		oldTimeout := timeoutConn.Timeout()
		if oldTimeout > 0 && timeout >= oldTimeout {
			return ctx, conn
		}
		if timeoutConn.SetTimeout(timeout) {
			return ctx, conn
		}
	}
	err := conn.SetReadDeadline(time.Time{})
	if err == nil {
		return NewTimeoutPacketConn(ctx, conn, timeout)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	instance := New(ctx, cancel, timeout)
	return ctx, &TimerPacketConn{conn, instance}
}

func (c *TimerPacketConn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	destination, err = c.PacketConn.ReadPacket(buffer)
	if err == nil {
		c.instance.Update()
	}
	return
}

func (c *TimerPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	err := c.PacketConn.WritePacket(buffer, destination)
	if err == nil {
		c.instance.Update()
	}
	return err
}

func (c *TimerPacketConn) Timeout() time.Duration {
	return c.instance.Timeout()
}

func (c *TimerPacketConn) SetTimeout(timeout time.Duration) bool {
	return c.instance.SetTimeout(timeout)
}

func (c *TimerPacketConn) Close() error {
	return common.Close(
		c.PacketConn,
		c.instance,
	)
}

func (c *TimerPacketConn) Upstream() any {
	return c.PacketConn
}

// CreatePacketBatchWriter passes batch writes through to the connection
// beneath, when it takes them, updating the timer after each batch
// written, as WritePacket does after each packet.
func (c *TimerPacketConn) CreatePacketBatchWriter() (N.PacketBatchWriter, bool) {
	writer, ok := bufio.CreatePacketBatchWriter(c.PacketConn)
	if !ok {
		return nil, false
	}
	return &activeBatchWriter{writer: writer, active: func() { c.instance.Update() }}, true
}

// activeBatchWriter writes batches, calling active after each one written.
type activeBatchWriter struct {
	writer N.PacketBatchWriter
	active func()
}

func (w *activeBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	// A writer that reports each packet, as one pacing a batch does, keeps
	// the connection active through a batch longer than its timeout.
	err := N.WritePacketBatchProgress(w.writer, buffers, destinations, w.active)
	// A too-big batch of several packets counts as sent: over-refreshing an
	// all-oversized batch only keeps an idle mapping until its next timeout,
	// while under-refreshing would expire an active flow.
	if err == nil || N.IsPacketTooBig(err) && len(buffers) > 1 {
		w.active()
	}
	return err
}
