package hatSql

import "container/heap"

// Installed only in the isolated FTS-259 comparison. Each partition
// contributes at most one head, so one comparison restores order.
func (h *sqlPartitionKeysetHeap) pushHead(pair bool, head sqlPartitionKeysetHead) {
	if !pair {
		heap.Push(h, head)
		return
	}
	h.items = append(h.items, head)
	if len(h.items) == 2 && h.Less(1, 0) {
		h.Swap(1, 0)
	}
}

func (h *sqlPartitionKeysetHeap) popHead(pair bool) sqlPartitionKeysetHead {
	if !pair {
		return heap.Pop(h).(sqlPartitionKeysetHead)
	}
	head := h.items[0]
	last := len(h.items) - 1
	h.items[0] = h.items[last]
	h.items[last] = sqlPartitionKeysetHead{}
	h.items = h.items[:last]
	return head
}
