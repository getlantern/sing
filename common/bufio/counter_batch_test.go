package bufio

import (
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// progressBatchConn takes batches, reporting each packet as written.
type progressBatchConn struct {
	N.PacketConn
}

func (c *progressBatchConn) WritePacketBatch(buffers []*buf.Buffer, _ []M.Socksaddr) error {
	buf.ReleaseMulti(buffers)
	return nil
}

func (c *progressBatchConn) WritePacketBatchProgress(buffers []*buf.Buffer, _ []M.Socksaddr, progress func()) error {
	for _, b := range buffers {
		b.Release()
		progress()
	}
	return nil
}

// The counter's batch writer passes progress down to a writer that reports
// it, so a timeout wrapper above sees each packet of a paced batch.
func TestCounterBatchWriterForwardsProgress(t *testing.T) {
	var counted int64
	conn := NewCounterPacketConn(&progressBatchConn{}, nil, []N.CountFunc{func(n int64) { counted += n }})
	w, ok := CreatePacketBatchWriter(conn)
	if !ok {
		t.Fatal("batch writer not passed through")
	}
	var bufs []*buf.Buffer
	var dests []M.Socksaddr
	for range 3 {
		b := buf.New()
		b.WriteString("xy")
		bufs = append(bufs, b)
		dests = append(dests, M.Socksaddr{})
	}
	progressed := 0
	if err := N.WritePacketBatchProgress(w, bufs, dests, func() { progressed++ }); err != nil {
		t.Fatal(err)
	}
	if progressed != 3 || counted != 6 {
		t.Fatalf("progressed %d, counted %d; want 3, 6", progressed, counted)
	}
}
