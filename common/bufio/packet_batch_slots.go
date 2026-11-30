package bufio

import "github.com/sagernet/sing/common/buf"

// batchIdleKeep is how many slot buffers a batch reader keeps while its
// socket has nothing to read: about what a per-packet reader holds while it
// waits, rather than a whole batch's worth.
const batchIdleKeep = 4

// batchStartSlots is how many slots a read offers after the socket has
// been idle, whatever came before: a burst after sparse packets doesn't
// start from one or two, and a packet after a burst doesn't take a full
// batch of buffers.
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
// read packets: twice that, so a burst can grow, within 1 and limit. A flow
// reading a packet or two per wakeup offers a slot or two, rather than
// taking a whole batch of buffers it then hands back.
func nextSlotCount(read, limit int) int {
	return min(max(2*read, 1), limit)
}
