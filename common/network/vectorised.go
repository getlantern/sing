package network

import (
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

type VectorisedWriter interface {
	WriteVectorised(buffers []*buf.Buffer) error
}

type VectorisedWriteCreator interface {
	CreateVectorisedWriter() (VectorisedWriter, bool)
}

type VectorisedPacketWriter interface {
	WriteVectorisedPacket(buffers []*buf.Buffer, destination M.Socksaddr) error
}

type PacketBatchWriter interface {
	WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error
}

// PacketBatchProgressWriter is a PacketBatchWriter that can take a while over
// a batch, as one pacing its packets does. It calls progress after each
// packet written, so a wrapper tracking activity, like the timeout
// wrappers, sees the batch progress as it would packets written one by one.
// A wrapper that passes batches through should pass progress down too.
type PacketBatchProgressWriter interface {
	PacketBatchWriter
	WritePacketBatchProgress(buffers []*buf.Buffer, destinations []M.Socksaddr, progress func()) error
}

// WritePacketBatchProgress writes the batch with progress reported when the
// writer supports it, and as a plain batch otherwise.
func WritePacketBatchProgress(writer PacketBatchWriter, buffers []*buf.Buffer, destinations []M.Socksaddr, progress func()) error {
	if pw, ok := writer.(PacketBatchProgressWriter); ok && progress != nil {
		return pw.WritePacketBatchProgress(buffers, destinations, progress)
	}
	return writer.WritePacketBatch(buffers, destinations)
}

type PacketBatchWriteCreator interface {
	CreatePacketBatchWriter() (PacketBatchWriter, bool)
}

type ConnectedPacketBatchWriter interface {
	WriteConnectedPacketBatch(buffers []*buf.Buffer) error
}

type ConnectedPacketBatchWriteCreator interface {
	CreateConnectedPacketBatchWriter() (ConnectedPacketBatchWriter, bool)
}
