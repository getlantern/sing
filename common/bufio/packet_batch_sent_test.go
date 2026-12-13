package bufio

import (
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// tooBigWriter refuses packets longer than limit as too big for the path.
type tooBigWriter struct{ limit int }

func (w tooBigWriter) WritePacket(buffer *buf.Buffer, _ M.Socksaddr) error {
	defer buffer.Release()
	if buffer.Len() > w.limit {
		return N.ErrPacketTooBig
	}
	return nil
}

// The fallback batch writers report how many packets of a batch they sent
// when they skip those too big for the path, and none when all were.
func TestFallbackBatchWritersReportSent(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		payloads []string
		sent     int
	}{
		{[]string{"a", "too long", "b"}, 2},
		{[]string{"too long", "too long"}, 0},
	} {
		buffers := func() []*buf.Buffer {
			out := make([]*buf.Buffer, len(c.payloads))
			for i, p := range c.payloads {
				out[i] = buf.As([]byte(p)).ToOwned()
			}
			return out
		}
		err := (&fallbackPacketBatchWriter{tooBigWriter{1}}).WritePacketBatch(buffers(), make([]M.Socksaddr, len(c.payloads)))
		if sent := N.PacketBatchSent(err, len(c.payloads)); !N.IsPacketTooBig(err) || sent != c.sent {
			t.Errorf("%v: %v, sent %d, want %d", c.payloads, err, sent, c.sent)
		}
		err = (&fallbackConnectedPacketBatchWriter{tooBigWriter{1}}).WriteConnectedPacketBatch(buffers())
		if sent := N.PacketBatchSent(err, len(c.payloads)); !N.IsPacketTooBig(err) || sent != c.sent {
			t.Errorf("connected %v: %v, sent %d, want %d", c.payloads, err, sent, c.sent)
		}
	}
}
