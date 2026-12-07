package internal

type PriorityHeap struct {
	min  int
	max  int
	size int

	nodes  []*heapNode             // [bucket]head
	lookup map[*Computed]*heapNode // O(1) lookup by node
}

type heapNode struct {
	node   *Computed
	bucket int

	next *heapNode
	prev *heapNode
}

func NewHeap() *PriorityHeap {
	return &PriorityHeap{
		nodes:  make([]*heapNode, 16),
		lookup: make(map[*Computed]*heapNode),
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

	if h.nodes[bucket] == nil {
		h.nodes[bucket] = entry
		entry.prev = entry // tail pointer stored on head.prev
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
	h.size--
	if h.size == 0 {
		h.min = 0
		h.max = 0
	}
}

// Insert places node into the priority heap if not disposed and not already queued.
// Caller must hold Runtime lock.
func (h *PriorityHeap) Insert(node *Computed) {
	if node.HasFlag(FlagDisposed) {
		return
	}
	if _, ok := h.lookup[node]; ok {
		return
	}
	node.AddFlag(FlagInHeap)

	entry := &heapNode{node: node}
	h.lookup[node] = entry
	h.insertBucket(entry, node.GetHeight())
}

// Rebucket moves an already-queued node to newBucket if its topological height changed.
// Caller must hold Runtime lock.
func (h *PriorityHeap) Rebucket(node *Computed, newBucket int) {
	entry, ok := h.lookup[node]
	if !ok || entry.bucket == newBucket {
		return
	}
	h.unlinkBucket(entry)
	h.insertBucket(entry, newBucket)
}

// Remove deletes node from the heap using lookup as ground truth.
// Caller must hold Runtime lock.
func (h *PriorityHeap) Remove(node *Computed) {
	entry, ok := h.lookup[node]
	if !ok {
		node.RemoveFlag(FlagInHeap)
		return
	}
	delete(h.lookup, node)
	node.RemoveFlag(FlagInHeap)
	h.unlinkBucket(entry)
}

// PopMin removes and returns the lowest-height node in the heap, or nil if empty.
// Caller must hold Runtime lock.
func (h *PriorityHeap) PopMin() *Computed {
	if h.size == 0 {
		return nil
	}
	for h.min <= h.max {
		if entry := h.nodes[h.min]; entry != nil {
			node := entry.node
			h.Remove(node)
			return node
		}
		h.min++
	}
	return nil
}

// Clear empties the heap and resets all FlagInHeap flags.
// Caller must hold Runtime lock.
func (h *PriorityHeap) Clear() {
	for node, entry := range h.lookup {
		node.RemoveFlag(FlagInHeap)
		h.nodes[entry.bucket] = nil
		entry.prev = nil
		entry.next = nil
		delete(h.lookup, node)
	}
	h.size = 0
	h.min = 0
	h.max = 0
}
