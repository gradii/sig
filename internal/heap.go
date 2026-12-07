package internal

type heapNode struct {
	effect      *EffectNode
	next        *heapNode
	prev        *heapNode
	bucket      int32
	inHeap      bool
	inQueue     bool
	initialized bool
}

// PriorityHeap is a zero-allocation intrusive bucket priority queue ordered by topological height.
// Only EffectNodes enter PriorityHeap. All methods require the caller to hold Runtime.lock().
type PriorityHeap struct {
	min           int
	max           int
	size          int
	nodes         []*heapNode
	inlineBuckets [16]*heapNode
}

func (h *PriorityHeap) Len() int {
	return h.size
}

func (h *PriorityHeap) ensureCapacity(bucket int) {
	if len(h.nodes) == 0 {
		h.nodes = h.inlineBuckets[:]
	}
	if bucket < len(h.nodes) {
		return
	}
	newCap := len(h.nodes)
	for newCap <= bucket {
		newCap *= 2
	}
	grown := make([]*heapNode, newCap)
	copy(grown, h.nodes)
	h.nodes = grown
}

func (h *PriorityHeap) insertBucket(entry *heapNode, bucket int) {
	h.ensureCapacity(bucket)
	entry.bucket = int32(bucket)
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
	bucket := int(entry.bucket)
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

func (h *PriorityHeap) Insert(e *EffectNode) {
	if e.HasFlag(FlagDisposed) {
		return
	}
	entry := &e.heapEntry
	if entry.inHeap {
		return
	}
	entry.effect = e
	h.insertBucket(entry, e.GetHeight())
}

func (h *PriorityHeap) Rebucket(e *EffectNode, newBucket int) {
	entry := &e.heapEntry
	if !entry.inHeap || int(entry.bucket) == newBucket {
		return
	}
	h.unlinkBucket(entry)
	h.insertBucket(entry, newBucket)
}

func (h *PriorityHeap) Remove(e *EffectNode) {
	entry := &e.heapEntry
	if !entry.inHeap {
		return
	}
	h.unlinkBucket(entry)
}

func (h *PriorityHeap) PopMin() *EffectNode {
	if h.size == 0 {
		return nil
	}
	for h.min <= h.max {
		if entry := h.nodes[h.min]; entry != nil {
			e := entry.effect
			h.unlinkBucket(entry)
			return e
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
