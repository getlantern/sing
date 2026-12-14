//go:build linux || netbsd

package bufio

import (
	"io"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"unsafe"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/control"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/sys/unix"
)

var (
	_ N.PacketBatchReadWaiter          = (*syscallPacketBatchReadWaiter)(nil)
	_ N.ConnectedPacketBatchReadWaiter = (*syscallPacketBatchReadWaiter)(nil)
)

type mmsghdr struct {
	msgHdr unix.Msghdr
	msgLen uint32
}

type syscallPacketBatchReadWaiter struct {
	rawConn     syscall.RawConn
	connected   bool
	destination M.Socksaddr
	readErr     error
	readN       int
	// slots is how many slots the next read offers (see nextSlotCount).
	slots        int
	readFunc     func(fd uintptr) (done bool)
	buffers      []*buf.Buffer
	destinations []M.Socksaddr
	names        []unix.RawSockaddrAny
	iovecs       []unix.Iovec
	msgvec       []mmsghdr
	options      N.ReadWaitOptions
}

func createSyscallPacketBatchReadWaiter(reader any) (N.PacketBatchReadWaiter, bool) {
	rawConn := syscallPacketBatchRawConnForRead(reader)
	if rawConn == nil {
		return nil, false
	}
	if _, isConnected := syscallPacketBatchPeerDestination(rawConn); isConnected {
		return nil, false
	}
	return &syscallPacketBatchReadWaiter{rawConn: rawConn}, true
}

func createSyscallConnectedPacketBatchReadWaiter(reader any, destination M.Socksaddr) (N.ConnectedPacketBatchReadWaiter, bool) {
	rawConn := syscallPacketBatchRawConnForRead(reader)
	if rawConn == nil {
		return nil, false
	}
	peerDestination, isConnected := syscallPacketBatchPeerDestination(rawConn)
	if !isConnected {
		return nil, false
	}
	if !destination.IsValid() {
		destination = peerDestination
	}
	return &syscallPacketBatchReadWaiter{rawConn: rawConn, connected: true, destination: destination}, true
}

func (w *syscallPacketBatchReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	if options.BatchSize <= 0 {
		options.BatchSize = DefaultPacketReadBatchSize
	}
	w.options = options
	releaseSlotsFrom(w.buffers, 0)
	w.buffers = make([]*buf.Buffer, options.BatchSize)
	w.slots = min(batchStartSlots, options.BatchSize)
	if !w.connected {
		w.destinations = make([]M.Socksaddr, options.BatchSize)
		w.names = make([]unix.RawSockaddrAny, options.BatchSize)
	}
	w.iovecs = make([]unix.Iovec, options.BatchSize)
	w.msgvec = make([]mmsghdr, options.BatchSize)
	w.readFunc = func(fd uintptr) (done bool) {
		n := w.slots
		// The vectors point into the slots' buffers; cleared on the way
		// out, they don't keep buffers released or handed out reachable.
		defer clear(w.iovecs[:n])
		fillSlots(w.buffers, n, w.options.NewPacketBuffer)
		for i := 0; i < n; i++ {
			buffer := w.buffers[i]
			w.iovecs[i] = buffer.Iovec(buffer.FreeLen())
			w.msgvec[i] = mmsghdr{}
			if !w.connected {
				w.names[i] = unix.RawSockaddrAny{}
				w.msgvec[i].msgHdr.Name = (*byte)(unsafe.Pointer(&w.names[i]))
				w.msgvec[i].msgHdr.Namelen = unix.SizeofSockaddrAny
			}
			w.msgvec[i].msgHdr.Iov = &w.iovecs[i]
			w.msgvec[i].msgHdr.SetIovlen(1)
		}
		for {
			var errno syscall.Errno
			w.readN, errno = recvmmsg(int(fd), w.msgvec[:n], 0)
			switch errno {
			case 0:
				w.readErr = nil
			case syscall.EINTR:
				continue
			case syscall.EAGAIN:
				releaseSlotsFrom(w.buffers, min(n, batchIdleKeep))
				w.slots = min(w.slots, batchStartSlots)
				return false
			default:
				if errno == syscall.EWOULDBLOCK {
					releaseSlotsFrom(w.buffers, min(n, batchIdleKeep))
					w.slots = min(w.slots, batchStartSlots)
					return false
				}
				w.readErr = os.NewSyscallError("recvmmsg", errno)
			}
			break
		}
		if w.readN == 0 && w.readErr == nil {
			w.readErr = io.EOF
		}
		if w.readN > 0 {
			w.slots = nextSlotCount(w.readN, n, len(w.buffers))
			// Slots beyond what the next read offers go back now, not
			// held until then: the flow may go quiet after this burst.
			releaseSlotsFrom(w.buffers, max(w.slots, w.readN))
		}
		for i := 0; i < w.readN; i++ {
			buffer := w.buffers[i]
			buffer.Truncate(int(w.msgvec[i].msgLen))
			w.options.PostReturn(buffer)
			if !w.connected {
				w.destinations[i] = M.SocksaddrFromRawSockaddrAny(&w.names[i])
			}
		}
		return true
	}
	return false
}

func (w *syscallPacketBatchReadWaiter) WaitReadPackets() (buffers []*buf.Buffer, destinations []M.Socksaddr, err error) {
	if w.connected {
		return nil, nil, os.ErrInvalid
	}
	if w.readFunc == nil {
		return nil, nil, os.ErrInvalid
	}
	err = w.rawConn.Read(w.readFunc)
	if err != nil {
		if !E.IsTimeout(err) {
			// Closed, or failed: the slots won't be read into again.
			releaseSlotsFrom(w.buffers, 0)
		}
		return
	}
	if w.readErr != nil {
		releaseSlotsFrom(w.buffers, 0)
		if w.readErr == io.EOF {
			return nil, nil, io.EOF
		}
		return nil, nil, E.Cause(w.readErr, "raw read")
	}
	buffers = make([]*buf.Buffer, w.readN)
	destinations = make([]M.Socksaddr, w.readN)
	for i := 0; i < w.readN; i++ {
		buffers[i] = w.buffers[i]
		w.buffers[i] = nil
		destinations[i] = w.destinations[i]
	}
	w.readN = 0
	return
}

func (w *syscallPacketBatchReadWaiter) WaitReadConnectedPackets() (buffers []*buf.Buffer, destination M.Socksaddr, err error) {
	if !w.connected {
		return nil, M.Socksaddr{}, os.ErrInvalid
	}
	if w.readFunc == nil {
		return nil, M.Socksaddr{}, os.ErrInvalid
	}
	err = w.rawConn.Read(w.readFunc)
	if err != nil {
		if !E.IsTimeout(err) {
			// Closed, or failed: the slots won't be read into again.
			releaseSlotsFrom(w.buffers, 0)
		}
		return
	}
	if w.readErr != nil {
		releaseSlotsFrom(w.buffers, 0)
		if w.readErr == io.EOF {
			return nil, M.Socksaddr{}, io.EOF
		}
		return nil, M.Socksaddr{}, E.Cause(w.readErr, "raw read")
	}
	buffers = make([]*buf.Buffer, w.readN)
	for i := 0; i < w.readN; i++ {
		buffers[i] = w.buffers[i]
		w.buffers[i] = nil
	}
	w.readN = 0
	destination = w.destination
	return
}

var (
	_ N.PacketBatchWriter          = (*syscallPacketBatchWriter)(nil)
	_ N.ConnectedPacketBatchWriter = (*syscallPacketBatchWriter)(nil)
)

type syscallPacketBatchWriter struct {
	upstream  any
	scalar    N.PacketWriter
	rawConn   syscall.RawConn
	connected bool
	access    sync.Mutex
	localAddr netip.AddrPort
	names     []unix.RawSockaddrAny
	iovecs    []unix.Iovec
	msgvec    []mmsghdr
}

func createSyscallPacketBatchWriter(writer any) (N.PacketBatchWriter, bool) {
	rawConn := syscallPacketBatchRawConnForWrite(writer)
	if rawConn == nil {
		return nil, false
	}
	if _, isConnected := syscallPacketBatchPeerDestination(rawConn); isConnected {
		return nil, false
	}
	scalar := syscallPacketBatchScalarWriter(writer)
	if scalar == nil {
		return nil, false
	}
	return &syscallPacketBatchWriter{upstream: writer, scalar: scalar, rawConn: rawConn}, true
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

func createSyscallConnectedPacketBatchWriter(writer any) (N.ConnectedPacketBatchWriter, bool) {
	rawConn := syscallPacketBatchRawConnForWrite(writer)
	if rawConn == nil {
		return nil, false
	}
	if _, isConnected := syscallPacketBatchPeerDestination(rawConn); !isConnected {
		return nil, false
	}
	return &syscallPacketBatchWriter{upstream: writer, rawConn: rawConn, connected: true}, true
}

func (w *syscallPacketBatchWriter) WritePacketBatch(buffers []*buf.Buffer, destinations []M.Socksaddr) error {
	if w.connected {
		buf.ReleaseMulti(buffers)
		return os.ErrInvalid
	}
	// A destination's IPv6 zone has to name the sending interface, which the
	// raw sockaddrs don't carry: a batch with a scoped destination goes out
	// one packet at a time, in order, through the scalar writer.
	for _, destination := range destinations {
		if destination.Addr.Zone() != "" {
			return (&fallbackPacketBatchWriter{w.scalar}).WritePacketBatch(buffers, destinations)
		}
	}
	w.access.Lock()
	defer w.access.Unlock()
	defer buf.ReleaseMulti(buffers)
	if len(buffers) == 0 || len(buffers) != len(destinations) {
		return os.ErrInvalid
	}
	if !w.localAddr.IsValid() {
		err := control.Raw(w.rawConn, func(fd uintptr) error {
			name, err := unix.Getsockname(int(fd))
			if err != nil {
				return err
			}
			w.localAddr = M.AddrPortFromSockaddr(name)
			return nil
		})
		if err != nil {
			return err
		}
	}
	names := growSlice(w.names, len(buffers))
	iovecs := growSlice(w.iovecs, len(buffers))
	msgvec := growSlice(w.msgvec, len(buffers))
	defer func() {
		clear(iovecs)
		clear(msgvec)
		w.names = names[:0]
		w.iovecs = iovecs[:0]
		w.msgvec = msgvec[:0]
	}()
	for i, buffer := range buffers {
		names[i] = unix.RawSockaddrAny{}
		iovecs[i] = unix.Iovec{}
		msgvec[i] = mmsghdr{}
		msgvec[i].msgHdr.Name = (*byte)(unsafe.Pointer(&names[i]))
		msgvec[i].msgHdr.Namelen = M.AddrPortToRawSockaddrAny(&names[i], destinations[i].AddrPort(), w.localAddr.Addr().Is6())
		if !buffer.IsEmpty() {
			iovecs[i] = buffer.Iovec(buffer.Len())
			msgvec[i].msgHdr.Iov = &iovecs[i]
			msgvec[i].msgHdr.SetIovlen(1)
		}
	}
	writeMsgvec := msgvec
	var innerErr syscall.Errno
	var messageTooLong bool
	err := w.rawConn.Write(func(fd uintptr) (done bool) {
		for len(writeMsgvec) > 0 {
			n, errno := sendmmsg(int(fd), writeMsgvec, 0)
			switch errno {
			case 0:
			case syscall.EINTR:
				continue
			case syscall.EAGAIN:
				return false
			case syscall.EMSGSIZE:
				messageTooLong = true
				writeMsgvec = writeMsgvec[1:]
				continue
			default:
				if errno == syscall.EWOULDBLOCK {
					return false
				}
				innerErr = errno
				return true
			}
			if n == 0 {
				innerErr = syscall.EIO
				return true
			}
			writeMsgvec = writeMsgvec[n:]
		}
		return true
	})
	if innerErr != 0 {
		err = os.NewSyscallError("sendmmsg", innerErr)
	} else if err == nil && messageTooLong {
		err = os.NewSyscallError("sendmmsg", syscall.EMSGSIZE)
	}
	return err
}

func (w *syscallPacketBatchWriter) WriteConnectedPacketBatch(buffers []*buf.Buffer) error {
	if !w.connected {
		buf.ReleaseMulti(buffers)
		return os.ErrInvalid
	}
	w.access.Lock()
	defer w.access.Unlock()
	defer buf.ReleaseMulti(buffers)
	if len(buffers) == 0 {
		return os.ErrInvalid
	}
	iovecs := growSlice(w.iovecs, len(buffers))
	msgvec := growSlice(w.msgvec, len(buffers))
	defer func() {
		clear(iovecs)
		clear(msgvec)
		w.iovecs = iovecs[:0]
		w.msgvec = msgvec[:0]
	}()
	for i, buffer := range buffers {
		iovecs[i] = unix.Iovec{}
		msgvec[i] = mmsghdr{}
		if !buffer.IsEmpty() {
			iovecs[i] = buffer.Iovec(buffer.Len())
			msgvec[i].msgHdr.Iov = &iovecs[i]
			msgvec[i].msgHdr.SetIovlen(1)
		}
	}
	writeMsgvec := msgvec
	var innerErr syscall.Errno
	var messageTooLong bool
	err := w.rawConn.Write(func(fd uintptr) (done bool) {
		for len(writeMsgvec) > 0 {
			n, errno := sendmmsg(int(fd), writeMsgvec, 0)
			switch errno {
			case 0:
			case syscall.EINTR:
				continue
			case syscall.EAGAIN:
				return false
			case syscall.EMSGSIZE:
				messageTooLong = true
				writeMsgvec = writeMsgvec[1:]
				continue
			default:
				if errno == syscall.EWOULDBLOCK {
					return false
				}
				innerErr = errno
				return true
			}
			if n == 0 {
				innerErr = syscall.EIO
				return true
			}
			writeMsgvec = writeMsgvec[n:]
		}
		return true
	})
	if innerErr != 0 {
		err = os.NewSyscallError("sendmmsg", innerErr)
	} else if err == nil && messageTooLong {
		err = os.NewSyscallError("sendmmsg", syscall.EMSGSIZE)
	}
	return err
}

func (w *syscallPacketBatchWriter) Upstream() any {
	return w.upstream
}

func growSlice[T any](values []T, size int) []T {
	if cap(values) < size {
		return make([]T, size)
	}
	return values[:size]
}

func recvmmsg(fd int, msgvec []mmsghdr, flags int) (int, syscall.Errno) {
	return mmsgSyscall(unix.SYS_RECVMMSG, fd, msgvec, flags)
}

func sendmmsg(fd int, msgvec []mmsghdr, flags int) (int, syscall.Errno) {
	return mmsgSyscall(unix.SYS_SENDMMSG, fd, msgvec, flags)
}

func mmsgSyscall(trap uintptr, fd int, msgvec []mmsghdr, flags int) (int, syscall.Errno) {
	r0, _, errno := unix.Syscall6(trap, uintptr(fd), uintptr(unsafe.Pointer(&msgvec[0])), uintptr(len(msgvec)), uintptr(flags), 0, 0)
	if errno != 0 {
		return 0, errno
	}
	return int(r0), 0
}
