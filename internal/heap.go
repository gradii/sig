package internal

type heapNode struct {
	consumer *Consumer
	bucket   int
	inHeap   bool

	next *heapNode
	prev *heapNode
}

// PriorityHeap is a zero-allocation intrusive bucket priority queue ordered by topological height.
// All methods require the caller to hold Runtime.lock().
type PriorityHeap struct {
	min   int
	max   int
	size  int
	nodes []*heapNode
}

func NewHeap() *PriorityHeap {
	return &PriorityHeap{
		nodes: make([]*heapNode, 16),
	}
}

func (h *PriorityHeap) Len() int {
	return h.size
}

func (h *PriorityHeap) ensureCapacity(bucket int) {
	if bucket < len(h.nodes) {
		return
	}
	newCap := len(h.nodes)
	if newCap < 16 {
		newCap = 16
	}
	for newCap <= bucket {
		newCap *= 2
	}
	grown := make([]*heapNode, newCap)
	copy(grown, h.nodes)
	h.nodes = grown
}

func (h *PriorityHeap) insertBucket(entry *heapNode, bucket int) {
	h.ensureCapacity(bucket)
	entry.bucket = bucket
	entry.inHeap = true

	if h.nodes[bucket] == nil {
		h.nodes[bucket] = entry
		entry.prev = entry // tail stored on head.prev
		entry.next = nil
	} else {
		head := h.nodes[bucket]
		tail := head.prev

		tail.next = entry
		entry.prev = tail
		entry.next = nil
		head.prev = entry
	}

	if h.size == 0 {
		h.min = bucket
		h.max = bucket
	} else {
		if bucket < h.min {
			h.min = bucket
		}
		if bucket > h.max {
			h.max = bucket
		}
	}
	h.size++
}

func (h *PriorityHeap) unlinkBucket(entry *heapNode) {
	bucket := entry.bucket
	head := h.nodes[bucket]

	if entry.prev == entry {
		h.nodes[bucket] = nil
	} else {
		if entry == head {
			h.nodes[bucket] = entry.next
		} else {
			entry.prev.next = entry.next
		}

		next := entry.next
		if next == nil {
			next = head
		}
		next.prev = entry.prev
	}

	entry.prev = nil
	entry.next = nil
	entry.inHeap = false
	h.size--
	if h.size == 0 {
		h.min = 0
		h.max = 0
	}
}

func (h *PriorityHeap) Insert(c *Consumer) {
	if c.HasFlag(FlagDisposed) {
		return
	}
	entry := &c.heapEntry
	if entry.inHeap {
		return
	}
	entry.consumer = c
	c.AddFlag(FlagInHeap)
	h.insertBucket(entry, c.GetHeight())
}

func (h *PriorityHeap) Rebucket(c *Consumer, newBucket int) {
	entry := &c.heapEntry
	if !entry.inHeap || entry.bucket == newBucket {
		return
	}
	h.unlinkBucket(entry)
	h.insertBucket(entry, newBucket)
}

func (h *PriorityHeap) Remove(c *Consumer) {
	entry := &c.heapEntry
	if !entry.inHeap {
		c.RemoveFlag(FlagInHeap)
		return
	}
	c.RemoveFlag(FlagInHeap)
	h.unlinkBucket(entry)
}

func (h *PriorityHeap) PopMin() *Consumer {
	if h.size == 0 {
		return nil
	}
	for h.min <= h.max {
		if entry := h.nodes[h.min]; entry != nil {
			c := entry.consumer
			h.Remove(c)
			return c
		}
		h.min++
	}
	return nil
}

func (h *PriorityHeap) Clear() {
	if h.size == 0 {
		return
	}
	for i := h.min; i <= h.max; i++ {
		for entry := h.nodes[i]; entry != nil; {
			next := entry.next
			if entry.consumer != nil {
				entry.consumer.RemoveFlag(FlagInHeap)
			}
			entry.prev = nil
			entry.next = nil
			entry.inHeap = false
			entry = next
		}
		h.nodes[i] = nil
	}
	h.size = 0
	h.min = 0
	h.max = 0
}
