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
	if c.readErr != nil {
		err = c.readErr
		c.readErr = nil
		return
	}
	select {
	case p := <-c.data:
		buffer, err = c.readWaitBuffer(p)
		if err != nil {
			return
		}
		destination = p.destination
		return
	case <-c.ctx.Done():
		return nil, M.Socksaddr{}, io.ErrClosedPipe
	case <-c.readDeadline.Wait():
		return nil, M.Socksaddr{}, os.ErrDeadlineExceeded
	}
}

func (c *conn) readWaitBuffer(p packet) (*buf.Buffer, error) {
	if !c.readWaitOptions.NeedHeadroom() {
		return p.data, nil
	}
	buffer := c.readWaitOptions.NewPacketBuffer()
	_, err := buffer.Write(p.data.Bytes())
	if err != nil {
		buffer.Release()
		return nil, err
	}
	c.readWaitOptions.PostReturn(buffer)
	p.data.Release()
	return buffer, nil
}

func (c *conn) CreatePacketBatchReadWaiter() (N.PacketBatchReadWaiter, bool) {
	return c, true
}

// WaitReadPackets waits for a packet as WaitReadPacket does, then takes the
// packets already queued behind it, up to the batch size, without waiting.
// A queued packet that can't be read ends the batch: its error is returned
// by the next read, as reading packets one by one would have returned it
// after the ones before it.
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
		case p := <-c.data:
			buffer, err = c.readWaitBuffer(p)
			if err != nil {
				c.readErr = err
				return buffers, destinations, nil
			}
			buffers = append(buffers, buffer)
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
	if err == nil {
		w.conn.refresh()
	}
	return err
}

func (w *packetBatchWriter) Upstream() any {
	return w.conn
}
