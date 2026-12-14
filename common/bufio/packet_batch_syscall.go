//go:build linux || netbsd || darwin

package bufio

import (
	"net"
	"syscall"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/control"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/sys/unix"
)

// syscallPacketBatchRawConnForRead is the UDP socket that reader reads
// straight from, which recvmmsg may read in its place: reader is the socket
// or bufio's adapter of it, offers its raw conn for reads, or declares its
// reads replaceable, keeps no read deadline in software, and wraps such a
// reader. A reader that only exposes a socket, as one embedding a
// *net.UDPConn does, may filter or transform what it reads, so it isn't
// bypassed.
func syscallPacketBatchRawConnForRead(reader any) syscall.RawConn {
	rawConn, _ := syscallPacketBatchRawConn(reader, true)
	return rawConn
}

// syscallPacketBatchRawConnForWrite is the UDP socket that writer writes
// straight to, found as syscallPacketBatchRawConnForRead finds a reader's.
func syscallPacketBatchRawConnForWrite(writer any) syscall.RawConn {
	rawConn, _ := syscallPacketBatchRawConn(writer, false)
	return rawConn
}

// syscallPacketBatchScalarWriter writes a packet the batch writer for
// writer can't, one at a time to the same socket: the UDP socket found
// beneath writer, or else writer itself.
func syscallPacketBatchScalarWriter(writer any) N.PacketWriter {
	if _, udpConn := syscallPacketBatchRawConn(writer, false); udpConn != nil {
		return &ExtendedUDPConn{udpConn}
	}
	packetWriter, _ := writer.(N.PacketWriter)
	return packetWriter
}

// syscallPacketBatchRawConn walks down from x to the socket as described
// above, returning its raw conn, and the *net.UDPConn when it reached one.
func syscallPacketBatchRawConn(x any, read bool) (syscall.RawConn, *net.UDPConn) {
	for i := 0; x != nil && i < 8; i++ {
		var udpConn *net.UDPConn
		switch c := x.(type) {
		case *net.UDPConn:
			udpConn = c
		case *ExtendedUDPConn:
			udpConn = c.UDPConn
		}
		if udpConn != nil {
			rawConn, err := udpConn.SyscallConn()
			if err != nil {
				return nil, nil
			}
			return rawConn, udpConn
		}
		if read {
			if c, ok := x.(N.SyscallReader); ok {
				return c.SyscallConnForRead(), nil
			}
			if readsWithSoftDeadline(x) {
				return nil, nil
			}
			if u, ok := x.(N.ReaderWithUpstream); !ok || !u.ReaderReplaceable() {
				return nil, nil
			}
			if u, ok := x.(N.WithUpstreamReader); ok {
				x = u.UpstreamReader()
				continue
			}
		} else {
			if c, ok := x.(N.SyscallWriter); ok {
				return c.SyscallConnForWrite(), nil
			}
			if u, ok := x.(N.WriterWithUpstream); !ok || !u.WriterReplaceable() {
				return nil, nil
			}
			if u, ok := x.(N.WithUpstreamWriter); ok {
				x = u.UpstreamWriter()
				continue
			}
		}
		if u, ok := x.(common.WithUpstream); ok {
			x = u.Upstream()
			continue
		}
		return nil, nil
	}
	return nil, nil
}

func syscallPacketBatchPeerDestination(rawConn syscall.RawConn) (M.Socksaddr, bool) {
	if rawConn == nil {
		return M.Socksaddr{}, false
	}
	var destination M.Socksaddr
	err := control.Raw(rawConn, func(fd uintptr) error {
		peer, err := unix.Getpeername(int(fd))
		if err != nil {
			return err
		}
		destination = M.SocksaddrFromNetIP(M.AddrPortFromSockaddr(peer)).Unwrap()
		return nil
	})
	return destination, err == nil && destination.IsValid()
}
