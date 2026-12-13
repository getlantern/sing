//go:build darwin

package bufio

import (
	"io"
	"os"
	"sync"
	"syscall"
	"unsafe"

	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/sys/unix"
)

var (
	_ N.PacketBatchReadWaiter          = (*syscallPacketBatchReadWaiter)(nil)
	_ N.ConnectedPacketBatchReadWaiter = (*syscallPacketBatchReadWaiter)(nil)
)

type msghdrX struct {
	name       *byte
	namelen    uint32
	iov        *unix.Iovec
	iovlen     int32
	control    *byte
	controllen uint32
	flags      int32
	datalen    uint64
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
	msgvec       []msghdrX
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
	w.msgvec = make([]msghdrX, options.BatchSize)
	w.readFunc = func(fd uintptr) (done bool) {
		n := w.slots
		// The vectors point into the slots' buffers; cleared on the way
		// out, they don't keep buffers released or handed out reachable.
		defer clear(w.iovecs[:n])
		fillSlots(w.buffers, n, w.options.NewPacketBuffer)
		for i := 0; i < n; i++ {
			buffer := w.buffers[i]
			w.iovecs[i] = buffer.Iovec(buffer.FreeLen())
			w.msgvec[i] = msghdrX{
				iov:    &w.iovecs[i],
				iovlen: 1,
			}
			if !w.connected {
				w.names[i] = unix.RawSockaddrAny{}
				w.msgvec[i].name = (*byte)(unsafe.Pointer(&w.names[i]))
				w.msgvec[i].namelen = unix.SizeofSockaddrAny
			}
		}
		for {
			var errno syscall.Errno
			w.readN, errno = recvmsgX(int(fd), w.msgvec[:n], 0)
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
				w.readErr = os.NewSyscallError("recvmsg_x", errno)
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
			buffer.Truncate(int(w.msgvec[i].datalen))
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

var _ N.ConnectedPacketBatchWriter = (*syscallConnectedPacketBatchWriter)(nil)

type syscallConnectedPacketBatchWriter struct {
	upstream any
	rawConn  syscall.RawConn
	access   sync.Mutex
	iovecs   []unix.Iovec
	msgvec   []msghdrX
}

func createSyscallPacketBatchWriter(writer any) (N.PacketBatchWriter, bool) {
	return nil, false
}

func createSyscallConnectedPacketBatchWriter(writer any) (N.ConnectedPacketBatchWriter, bool) {
	rawConn := syscallPacketBatchRawConnForWrite(writer)
	if rawConn == nil {
		return nil, false
	}
	if _, isConnected := syscallPacketBatchPeerDestination(rawConn); !isConnected {
		return nil, false
	}
	return &syscallConnectedPacketBatchWriter{upstream: writer, rawConn: rawConn}, true
}

func (w *syscallConnectedPacketBatchWriter) WriteConnectedPacketBatch(buffers []*buf.Buffer) error {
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
		msgvec[i] = msghdrX{}
		if !buffer.IsEmpty() {
			iovecs[i] = buffer.Iovec(buffer.Len())
			msgvec[i].iov = &iovecs[i]
			msgvec[i].iovlen = 1
		}
	}
	writeMsgvec := msgvec
	maxBatchSize := len(writeMsgvec)
	var innerErr syscall.Errno
	var skipped int
	err := w.rawConn.Write(func(fd uintptr) (done bool) {
		for len(writeMsgvec) > 0 {
			batchSize := min(maxBatchSize, len(writeMsgvec))
			n, errno := sendmsgX(int(fd), writeMsgvec[:batchSize], 0)
			switch {
			case errno == 0:
			case errno == syscall.EINTR:
				continue
			case errno == syscall.EMSGSIZE && batchSize > 1:
				maxBatchSize = (batchSize + 1) / 2
				continue
			case errno == syscall.EMSGSIZE:
				skipped++
				writeMsgvec = writeMsgvec[1:]
				maxBatchSize = len(writeMsgvec)
				continue
			case errno == syscall.EAGAIN || errno == syscall.EWOULDBLOCK:
				return false
			default:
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
		err = os.NewSyscallError("sendmsg_x", innerErr)
	} else if err == nil && skipped > 0 {
		err = &N.PartialPacketBatchError{Sent: len(msgvec) - skipped, Err: os.NewSyscallError("sendmsg_x", syscall.EMSGSIZE)}
	}
	return err
}

func (w *syscallConnectedPacketBatchWriter) Upstream() any {
	return w.upstream
}

func growSlice[T any](values []T, size int) []T {
	if cap(values) < size {
		return make([]T, size)
	}
	return values[:size]
}

func recvmsgX(fd int, msgvec []msghdrX, flags int) (int, syscall.Errno) {
	//nolint:staticcheck
	return msgxSyscall(unix.SYS_RECVMSG_X, fd, msgvec, flags)
}

func sendmsgX(fd int, msgvec []msghdrX, flags int) (int, syscall.Errno) {
	//nolint:staticcheck
	return msgxSyscall(unix.SYS_SENDMSG_X, fd, msgvec, flags)
}

func msgxSyscall(trap uintptr, fd int, msgvec []msghdrX, flags int) (int, syscall.Errno) {
	r0, _, errno := unix.Syscall6(trap, uintptr(fd), uintptr(unsafe.Pointer(&msgvec[0])), uintptr(len(msgvec)), uintptr(flags), 0, 0)
	if errno != 0 {
		return 0, errno
	}
	return int(r0), 0
}
