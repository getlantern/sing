package bufio

import "github.com/sagernet/sing/common/buf"

// batchIdleKeep is how many slot buffers a batch reader keeps while its
// socket has nothing to read: about what a per-packet reader holds while it
// waits, rather than a whole batch's worth.
const batchIdleKeep = 4

// batchStartSlots is how many slots a reader's first read offers, and the
// most a read offers after the socket has been idle: a packet after a burst
// doesn't take a full batch of buffers.
//
// A reader keeps up to batchIdleKeep slots while it waits; if the flow then
// ends on a read deadline, they go to the GC rather than back to the pool,
// as the copy loops drop a reader without releasing it.
const batchStartSlots = 8

// fillSlots readies buffers[:n] for a read, taking a buffer for each empty
// slot, and returns any held beyond n to the pool.
func fillSlots(buffers []*buf.Buffer, n int, newBuffer func() *buf.Buffer) {
	for i := range buffers {
		switch {
		case i < n && buffers[i] == nil:
			buffers[i] = newBuffer()
		case i >= n && buffers[i] != nil:
			buffers[i].Release()
			buffers[i] = nil
		}
	}
}

// releaseSlotsFrom returns the buffers held from index from on to the pool.
func releaseSlotsFrom(buffers []*buf.Buffer, from int) {
	for i := from; i < len(buffers); i++ {
		if buffers[i] != nil {
			buffers[i].Release()
			buffers[i] = nil
		}
	}
}

// nextSlotCount is how many slots to offer the read after one that returned
// read packets of offered: four times that when it filled every slot, as
// more of a burst is likely waiting, otherwise twice, within 1 and limit. A
// flow reading a packet or two per wakeup offers a slot or two, rather than
// taking a whole batch of buffers it then hands back, and a burst after it
// reaches a full batch in a few reads.
func nextSlotCount(read, offered, limit int) int {
	if read >= offered {
		return min(max(4*read, 1), limit)
	}
	return min(max(2*read, 1), limit)
}
