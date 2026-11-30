package uot

import (
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var (
	_ N.NetPacketConn    = (*Conn)(nil)
	_ N.PacketReadWaiter = (*Conn)(nil)
)

type Conn struct {
	net.Conn
	isConnect       bool
	destination     M.Socksaddr
	writer          N.VectorisedWriter
	readWaitOptions N.ReadWaitOptions
	writeAccess     sync.Mutex
}

func NewConn(conn net.Conn, request Request) *Conn {
	return &Conn{
		Conn:        conn,
		isConnect:   request.IsConnect,
		destination: request.Destination,
		writer:      bufio.NewVectorisedWriter(conn),
	}
}

func (c *Conn) Read(p []byte) (n int, err error) {
	n, _, err = c.ReadFrom(p)
	return
}

func (c *Conn) Write(p []byte) (n int, err error) {
	return c.WriteTo(p, c.destination)
}

func (c *Conn) RemoteAddr() net.Addr {
	return c.destination
}

func (c *Conn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	var destination M.Socksaddr
	if c.isConnect {
		destination = c.destination
	} else {
		destination, err = AddrParser.ReadAddrPort(c.Conn)
		if err != nil {
			return
		}
	}
	var length uint16
	err = binary.Read(c.Conn, binary.BigEndian, &length)
	if err != nil {
		return
	}
	if len(p) < int(length) {
		err = E.Cause(io.ErrShortBuffer, "UoT read")
		return
	}
	n, err = io.ReadFull(c.Conn, p[:length])
	if err == nil {
		addr = destination.UDPAddr()
	}
	return
}

func (c *Conn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	err = c.WritePacket(buf.As(p), M.SocksaddrFromNet(addr))
	if err != nil {
		return
	}
	return len(p), nil
}

func (c *Conn) ReadPacket(buffer *buf.Buffer) (destination M.Socksaddr, err error) {
	if c.isConnect {
		destination = c.destination
	} else {
		destination, err = AddrParser.ReadAddrPort(c.Conn)
		if err != nil {
			return
		}
	}
	var length uint16
	err = binary.Read(c.Conn, binary.BigEndian, &length)
	if err != nil {
		return
	}
	_, err = buffer.ReadFullFrom(c.Conn, int(length))
	if err != nil {
		return M.Socksaddr{}, E.Cause(err, "UoT read")
	}
	return
}

func (c *Conn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	c.writeAccess.Lock()
	defer c.writeAccess.Unlock()

	headerLen := 2
	if !c.isConnect {
		headerLen += AddrParser.AddrPortLen(destination)
	}
	header := buf.NewSize(headerLen)
	if !c.isConnect {
		err := AddrParser.WriteAddrPort(header, destination)
		if err != nil {
			header.Release()
			buffer.Release()
			return err
		}
	}
	common.Must(binary.Write(header, binary.BigEndian, uint16(buffer.Len())))
	return c.writer.WriteVectorised([]*buf.Buffer{header, buffer})
}

func (c *Conn) NeedAdditionalReadDeadline() bool {
	return true
}

func (c *Conn) Upstream() any {
	return c.Conn
}

// WritePacketBatch writes the packets, each framed as WritePacket frames
// one, in as few writes as fit batchWriteLimit: a burst goes down the
// stream in one write or a few rather than one per packet. It releases the
// buffers.
func (c *Conn) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	if len(buffers) == 0 {
		return nil
	}
	if len(destinations) != len(buffers) {
		buf.ReleaseMulti(buffers)
		return os.ErrInvalid
	}
	c.writeAccess.Lock()
	defer c.writeAccess.Unlock()
	vec := make([]*buf.Buffer, 0, 2*len(buffers))
	size := 0
	for i, buffer := range buffers {
		headerLen := 2
		if !c.isConnect {
			headerLen += AddrParser.AddrPortLen(destinations[i])
		}
		if len(vec) > 0 && size+headerLen+buffer.Len() > batchWriteLimit {
			if err := c.writer.WriteVectorised(vec); err != nil {
				buf.ReleaseMulti(buffers[i:])
				return err
			}
			vec, size = vec[:0], 0
		}
		header := buf.NewSize(headerLen)
		if !c.isConnect {
			if err := AddrParser.WriteAddrPort(header, destinations[i]); err != nil {
				header.Release()
				buf.ReleaseMulti(vec)
				buf.ReleaseMulti(buffers[i:])
				return err
			}
		}
		common.Must(binary.Write(header, binary.BigEndian, uint16(buffer.Len())))
		vec = append(vec, header, buffer)
		size += headerLen + buffer.Len()
	}
	return c.writer.WriteVectorised(vec)
}

// batchWriteLimit bounds one write of a batch: over a conn that isn't a
// vectorised writer, a larger vector is copied into a buffer allocated for
// it rather than a pooled one.
const batchWriteLimit = 65535
