package udpnat

import (
	"io"
	"os"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var (
	_ N.PacketReadWaiter           = (*conn)(nil)
	_ N.PacketBatchReadWaitCreator = (*conn)(nil)
	_ N.PacketBatchReadWaiter      = (*conn)(nil)
	_ N.PacketBatchWriteCreator    = (*conn)(nil)
	_ N.PacketBatchProgressWriter  = (*packetBatchWriter)(nil)
)

func (c *conn) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	c.readWaitOptions = options
	return false
}

func (c *conn) WaitReadPacket() (buffer *buf.Buffer, destination M.Socksaddr, err error) {
	select {
	case p := <-c.data:
		return c.readWaitOptions.Copy(p.data), p.destination, nil
	case <-c.ctx.Done():
		return nil, M.Socksaddr{}, io.ErrClosedPipe
	case <-c.readDeadline.Wait():
		return nil, M.Socksaddr{}, os.ErrDeadlineExceeded
	}
}

func (c *conn) CreatePacketBatchReadWaiter() (N.PacketBatchReadWaiter, bool) {
	return c, true
}

// WaitReadPackets waits for a packet as WaitReadPacket does, then takes the
// packets already queued behind it, up to the batch size, without waiting.
// It stops taking them once the conn is closed or its read deadline has
// passed, leaving the rest queued.
func (c *conn) WaitReadPackets() (buffers []*buf.Buffer, destinations []M.Socksaddr, err error) {
	buffer, destination, err := c.WaitReadPacket()
	if err != nil {
		return nil, nil, err
	}
	batchSize := c.readWaitOptions.BatchSize
	if batchSize <= 0 {
		batchSize = 1
	}
	buffers = append(buffers, buffer)
	destinations = append(destinations, destination)
	for len(buffers) < batchSize {
		select {
		case <-c.ctx.Done():
			return
		case <-c.readDeadline.Wait():
			return
		default:
		}
		select {
		case p := <-c.data:
			buffers = append(buffers, c.readWaitOptions.Copy(p.data))
			destinations = append(destinations, p.destination)
		default:
			return
		}
	}
	return
}

// CreatePacketBatchWriter offers a batch writer when the writer back to the
// source has one, refreshing the mapping on success as WritePacket does.
func (c *conn) CreatePacketBatchWriter() (N.PacketBatchWriter, bool) {
	writer, created := bufio.CreatePacketBatchWriter(c.source)
	if !created {
		return nil, false
	}
	return &packetBatchWriter{conn: c, writer: writer}, true
}

type packetBatchWriter struct {
	conn   *conn
	writer N.PacketBatchWriter
}

func (w *packetBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	return w.WritePacketBatchProgress(buffers, destinations, nil)
}

// WritePacketBatchProgress refreshes the mapping after each packet a pacing
// writer beneath reports, as well as after the batch, so a batch longer
// than the mapping's timeout doesn't let it expire mid-batch.
func (w *packetBatchWriter) WritePacketBatchProgress(buffers []*buf.Buffer, destinations []M.Socksaddr, progress func()) error {
	refresh := func() {
		w.conn.refresh()
		if progress != nil {
			progress()
		}
	}
	err := N.WritePacketBatchProgress(w.writer, buffers, destinations, refresh)
	// A too-big batch of several packets counts as sent: over-refreshing an
	// all-oversized batch only keeps an idle mapping until its next timeout,
	// while under-refreshing would expire an active flow.
	if err == nil || N.IsPacketTooBig(err) && len(buffers) > 1 {
		w.conn.refresh()
	}
	return err
}

func (w *packetBatchWriter) Upstream() any {
	return w.conn
}
