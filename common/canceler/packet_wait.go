package canceler

import (
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type timerPackerReadWaiter struct {
	*TimerPacketConn
	readWaiter N.PacketReadWaiter
}

func (c *TimerPacketConn) CreateReadWaiter() (N.PacketReadWaiter, bool) {
	readWaiter, isReadWaiter := bufio.CreatePacketReadWaiter(c.PacketConn)
	if !isReadWaiter {
		return nil, false
	}
	return &timerPackerReadWaiter{c, readWaiter}, true
}

func (w *timerPackerReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	return w.readWaiter.InitializeReadWaiter(options)
}

func (w *timerPackerReadWaiter) WaitReadPacket() (buffer *buf.Buffer, destination M.Socksaddr, err error) {
	buffer, destination, err = w.readWaiter.WaitReadPacket()
	if err == nil {
		w.instance.Update()
	}
	return
}

type timeoutPacketReadWaiter struct {
	*TimeoutPacketConn
	readWaiter N.PacketReadWaiter
}

func (c *TimeoutPacketConn) CreateReadWaiter() (N.PacketReadWaiter, bool) {
	// With the read deadline installed, a deadline wrapper beneath, which
	// enforces it only on reads through itself, isn't skipped.
	if c.setReadDeadline() != nil {
		return nil, false
	}
	readWaiter, isReadWaiter := bufio.CreatePacketReadWaiter(c.PacketConn)
	if !isReadWaiter {
		return nil, false
	}
	return &timeoutPacketReadWaiter{c, readWaiter}, true
}

func (w *timeoutPacketReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	return w.readWaiter.InitializeReadWaiter(options)
}

func (w *timeoutPacketReadWaiter) WaitReadPacket() (buffer *buf.Buffer, destination M.Socksaddr, err error) {
	for {
		err = w.setReadDeadline()
		if err != nil {
			return
		}
		buffer, destination, err = w.readWaiter.WaitReadPacket()
		if err == nil {
			w.updateActive()
			return
		} else if E.IsTimeout(err) {
			if w.isInactive() {
				w.cancel(err)
				return
			}
		} else {
			return
		}
	}
}

var (
	_ N.PacketBatchReadWaitCreator = (*TimerPacketConn)(nil)
	_ N.PacketBatchReadWaitCreator = (*TimeoutPacketConn)(nil)
)

type timerPacketBatchReadWaiter struct {
	*TimerPacketConn
	readWaiter N.PacketBatchReadWaiter
}

// CreatePacketBatchReadWaiter passes batch reads through to the connection
// beneath, when it gives them, updating the timer after each batch read as
// ReadPacket does after each packet.
func (c *TimerPacketConn) CreatePacketBatchReadWaiter() (N.PacketBatchReadWaiter, bool) {
	readWaiter, isReadWaiter := bufio.CreatePacketBatchReadWaiter(c.PacketConn)
	if !isReadWaiter {
		return nil, false
	}
	return &timerPacketBatchReadWaiter{c, readWaiter}, true
}

func (w *timerPacketBatchReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	return w.readWaiter.InitializeReadWaiter(options)
}

func (w *timerPacketBatchReadWaiter) WaitReadPackets() (buffers []*buf.Buffer, destinations []M.Socksaddr, err error) {
	buffers, destinations, err = w.readWaiter.WaitReadPackets()
	if err == nil {
		w.instance.Update()
	}
	return
}

type timeoutPacketBatchReadWaiter struct {
	*TimeoutPacketConn
	readWaiter N.PacketBatchReadWaiter
}

// CreatePacketBatchReadWaiter passes batch reads through to the connection
// beneath, when it gives them, waiting with the read deadline and checking
// for inactivity as ReadPacket does. The deadline is installed before the
// reader beneath is chosen, as CreateReadWaiter installs it.
func (c *TimeoutPacketConn) CreatePacketBatchReadWaiter() (N.PacketBatchReadWaiter, bool) {
	if c.setReadDeadline() != nil {
		return nil, false
	}
	readWaiter, isReadWaiter := bufio.CreatePacketBatchReadWaiter(c.PacketConn)
	if !isReadWaiter {
		return nil, false
	}
	return &timeoutPacketBatchReadWaiter{c, readWaiter}, true
}

func (w *timeoutPacketBatchReadWaiter) InitializeReadWaiter(options N.ReadWaitOptions) (needCopy bool) {
	return w.readWaiter.InitializeReadWaiter(options)
}

func (w *timeoutPacketBatchReadWaiter) WaitReadPackets() (buffers []*buf.Buffer, destinations []M.Socksaddr, err error) {
	for {
		err = w.setReadDeadline()
		if err != nil {
			return
		}
		buffers, destinations, err = w.readWaiter.WaitReadPackets()
		if err == nil {
			w.updateActive()
			return
		} else if E.IsTimeout(err) {
			if w.isInactive() {
				w.cancel(err)
				return
			}
		} else {
			return
		}
	}
}
