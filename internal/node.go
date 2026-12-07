package internal

import "sync"

type NodeFlags uint8

const (
	FlagNone     NodeFlags = 0
	FlagCheck    NodeFlags = 1 << 0 // transitive upstream changed; validate dep versions before recomputing
	FlagDirty    NodeFlags = 1 << 1 // direct dependency changed; must recompute
	FlagInHeap   NodeFlags = 1 << 2 // node is currently present in Runtime.heap
	FlagDisposed NodeFlags = 1 << 3 // node has been permanently disposed
)

type ReactiveNode struct {
	rt *Runtime
	mu sync.RWMutex

	flags  NodeFlags
	height int
}

func (r *Runtime) NewNode() *ReactiveNode {
	return &ReactiveNode{rt: r}
}

func (n *ReactiveNode) lock() {
	if !n.rt.singleThreaded {
		n.mu.Lock()
	}
}

func (n *ReactiveNode) unlock() {
	if !n.rt.singleThreaded {
		n.mu.Unlock()
	}
}

func (n *ReactiveNode) rlock() {
	if !n.rt.singleThreaded {
		n.mu.RLock()
	}
}

func (n *ReactiveNode) runlock() {
	if !n.rt.singleThreaded {
		n.mu.RUnlock()
	}
}

func (n *ReactiveNode) HasFlag(flag NodeFlags) bool {
	n.rlock()
	has := n.flags&flag != 0
	n.runlock()
	return has
}

func (n *ReactiveNode) AddFlag(flag NodeFlags) {
	n.lock()
	n.flags |= flag
	n.unlock()
}

func (n *ReactiveNode) RemoveFlag(flag NodeFlags) {
	n.lock()
	n.flags &^= flag
	n.unlock()
}

func (n *ReactiveNode) GetHeight() int {
	n.rlock()
	h := n.height
	n.runlock()
	return h
}

func (n *ReactiveNode) SetHeight(h int) {
	n.lock()
	n.height = h
	n.unlock()
}
