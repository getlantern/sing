package network

import (
	"errors"
	"sync"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

type PacketBuffer struct {
	Buffer      *buf.Buffer
	Destination M.Socksaddr
}

var packetPool = sync.Pool{
	New: func() any {
		return new(PacketBuffer)
	},
}

func NewPacketBuffer() *PacketBuffer {
	return packetPool.Get().(*PacketBuffer)
}

func PutPacketBuffer(packet *PacketBuffer) {
	*packet = PacketBuffer{}
	packetPool.Put(packet)
}

func ReleaseMultiPacketBuffer(packetBuffers []*PacketBuffer) {
	for _, packet := range packetBuffers {
		packet.Buffer.Release()
		PutPacketBuffer(packet)
	}
}

func IsPacketTooBig(err error) bool {
	return errors.Is(err, ErrPacketTooBig)
}

// PartialPacketBatchError is the error of a batch write that sent some of
// its packets: Err, as for a packet too big for the path, which a writer
// skips to send the rest.
type PartialPacketBatchError struct {
	Sent int
	Err  error
}

func (e *PartialPacketBatchError) Error() string { return e.Err.Error() }
func (e *PartialPacketBatchError) Unwrap() error { return e.Err }

// PacketBatchSent is how many packets of a batch of n a write that returned
// err sent: all of them if err is nil, those a PartialPacketBatchError
// reports, and otherwise none.
func PacketBatchSent(err error, n int) int {
	if err == nil {
		return n
	}
	var partial *PartialPacketBatchError
	if errors.As(err, &partial) {
		return partial.Sent
	}
	return 0
}
