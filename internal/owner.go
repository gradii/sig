package internal

import (
	"iter"
	"sync"
)

// reentrantMutex serializes cross-goroutine execution on an Owner while allowing
// same-goroutine re-entry without spinning (safe under GOMAXPROCS=1 and WASM).
type reentrantMutex struct {
	mu       sync.Mutex
	ownerGID int64
	depth    int
	waitCh   chan struct{}
}

func (m *reentrantMutex) lock(singleThreaded bool) {
	if singleThreaded {
		return
	}
	gid := getGID()
	for {
		m.mu.Lock()
		if m.depth == 0 {
			m.ownerGID = gid
			m.depth = 1
			m.mu.Unlock()
			return
		}
		if m.ownerGID == gid {
			m.depth++
			m.mu.Unlock()
			return
		}
		ch := m.waitCh
		if ch == nil {
			ch = make(chan struct{})
			m.waitCh = ch
		}
		m.mu.Unlock()
		<-ch
	}
}

func (m *reentrantMutex) unlock(singleThreaded bool) {
	if singleThreaded {
		return
	}
	m.mu.Lock()
	m.depth--
	if m.depth == 0 {
		m.ownerGID = 0
		if m.waitCh != nil {
			close(m.waitCh)
			m.waitCh = nil
		}
	}
	m.mu.Unlock()
}

type Owner struct {
	rt  *Runtime
	mu  sync.RWMutex
	run reentrantMutex

	disposed   bool
	isComputed bool

	cleanups         []func()
	errorListeners   []func(any)
	disposeListeners []func()
	context          map[uint64]any // lazily allocated on first setContext

	// parent is set once at construction and never mutated, allowing lock-free
	// ancestor walks in recover() and Context.Value().
	parent *Owner

	// attached, prevSibling, and nextSibling are guarded exclusively by parent.mu.
	attached    bool
	prevSibling *Owner
	nextSibling *Owner

	// childrenHead is guarded by this Owner's mu.
	childrenHead *Owner
}

func newRootOwner(r *Runtime) *Owner {
	return &Owner{rt: r}
}

func (r *Runtime) NewOwner() *Owner {
	return r.newOwner(false)
}

func (r *Runtime) newOwner(isComputed bool) *Owner {
	if r.isDisposed() {
		return &Owner{
			rt:         r,
			isComputed: isComputed,
			disposed:   true,
		}
	}

	parent := r.CurrentOwner()
	if parent == nil && r.rootOwner != nil {
		parent = r.rootOwner
	}

	o := &Owner{
		rt:         r,
		isComputed: isComputed,
		parent:     parent,
	}

	if parent != nil {
		parent.AddChild(o)
	}

	return o
}

func (n *Owner) lock() {
	if !n.rt.singleThreaded {
		n.mu.Lock()
	}
}

func (n *Owner) unlock() {
	if !n.rt.singleThreaded {
		n.mu.Unlock()
	}
}

func (n *Owner) rlock() {
	if !n.rt.singleThreaded {
		n.mu.RLock()
	}
}

func (n *Owner) runlock() {
	if !n.rt.singleThreaded {
		n.mu.RUnlock()
	}
}

func (o *Owner) Run(fn func() error) (err error) {
	if o.rt.isDisposed() {
		return nil
	}

	o.run.lock(o.rt.singleThreaded)
	defer o.run.unlock(o.rt.singleThreaded)

	if !o.isComputed {
		o.lock()
		o.disposed = false
		o.unlock()

		if o.parent != nil {
			o.parent.AddChild(o)
		}
	}

	o.rt.tracker.RunWithOwner(o, func() { err = fn() })
	return err
}

func (parent *Owner) AddChild(child *Owner) {
	parent.lock()
	defer parent.unlock()

	if parent.disposed || child.attached {
		return
	}

	child.attached = true
	child.prevSibling = nil
	child.nextSibling = parent.childrenHead

	if parent.childrenHead != nil {
		parent.childrenHead.prevSibling = child
	}

	parent.childrenHead = child
}

func (parent *Owner) removeChild(child *Owner) {
	parent.lock()
	defer parent.unlock()

	if !child.attached {
		return
	}

	if child == parent.childrenHead {
		parent.childrenHead = child.nextSibling
		if parent.childrenHead != nil {
			parent.childrenHead.prevSibling = nil
		}
	} else {
		if child.prevSibling != nil {
			child.prevSibling.nextSibling = child.nextSibling
		}
		if child.nextSibling != nil {
			child.nextSibling.prevSibling = child.prevSibling
		}
	}

	child.prevSibling = nil
	child.nextSibling = nil
	child.attached = false
}

func (n *Owner) detachFromParent() {
	if n.parent != nil {
		n.parent.removeChild(n)
	}
}

func (n *Owner) Children() iter.Seq[*Owner] {
	return func(yield func(*Owner) bool) {
		n.rlock()
		var snapshot []*Owner
		for child := n.childrenHead; child != nil; child = child.nextSibling {
			snapshot = append(snapshot, child)
		}
		n.runlock()

		for _, child := range snapshot {
			if !yield(child) {
				return
			}
		}
	}
}

func (n *Owner) Cleanup() {
	n.run.lock(n.rt.singleThreaded)
	defer n.run.unlock(n.rt.singleThreaded)

	var firstUnhandled any
	n.cleanupWith(&firstUnhandled)
	if firstUnhandled != nil {
		panic(firstUnhandled)
	}
}

func (n *Owner) Dispose() {
	n.run.lock(n.rt.singleThreaded)
	defer n.run.unlock(n.rt.singleThreaded)
	defer n.detachFromParent()

	var firstUnhandled any
	n.disposeWith(&firstUnhandled)
	if firstUnhandled != nil {
		panic(firstUnhandled)
	}
}

func (n *Owner) disposeWith(firstUnhandled *any) {
	n.lock()
	n.disposed = true
	n.unlock()

	n.cleanupWith(firstUnhandled)

	n.lock()
	fns := n.disposeListeners
	n.disposeListeners = nil
	n.unlock()

	for _, fn := range fns {
		n.callCleanupStep(fn, firstUnhandled)
	}
}

func (n *Owner) cleanupWith(firstUnhandled *any) {
	n.disposeChildrenWith(firstUnhandled)

	n.lock()
	fns := n.cleanups
	n.cleanups = nil
	n.unlock()

	for _, fn := range fns {
		n.callCleanupStep(fn, firstUnhandled)
	}
}

func (n *Owner) DisposeChildren() {
	var firstUnhandled any
	n.disposeChildrenWith(&firstUnhandled)
	if firstUnhandled != nil {
		panic(firstUnhandled)
	}
}

func (n *Owner) disposeChildrenWith(firstUnhandled *any) {
	n.lock()
	if n.childrenHead == nil {
		n.unlock()
		return
	}

	var stackBuf [8]*Owner
	children := stackBuf[:0]
	for child := n.childrenHead; child != nil; {
		next := child.nextSibling
		child.prevSibling = nil
		child.nextSibling = nil
		child.attached = false
		children = append(children, child)
		child = next
	}
	n.childrenHead = nil
	n.unlock()

	for _, child := range children {
		func(c *Owner) {
			defer func() {
				if r := recover(); r != nil {
					// c.Dispose() already attempted ancestor OnError recovery via tryHandlePanic;
					// if it still re-panicked, no OnError listener existed. Record and continue disposing siblings.
					if *firstUnhandled == nil {
						*firstUnhandled = r
					}
				}
			}()
			c.Dispose()
		}(child)
	}
}

func (n *Owner) callCleanupStep(fn func(), firstUnhandled *any) {
	defer func() {
		if r := recover(); r != nil {
			if !n.tryHandlePanic(r) && *firstUnhandled == nil {
				*firstUnhandled = r
			}
		}
	}()
	fn()
}

// OnCleanup registers a function to be called ONCE when this node recomputes (for Computed) AND when the owner is disposed.
func (n *Owner) OnCleanup(fn func()) {
	if n.rt.isDisposed() {
		return
	}

	n.lock()
	if !n.isComputed {
		n.disposed = false
	}
	n.cleanups = append(n.cleanups, fn)
	n.unlock()

	if !n.isComputed && n.parent != nil {
		n.parent.AddChild(n)
	}
}

// OnDispose registers a function to be called ONCE, only when the owner is disposed (not when a Computed node is recomputed).
func (n *Owner) OnDispose(fn func()) {
	n.lock()
	n.disposeListeners = append(n.disposeListeners, fn)
	n.unlock()
}

func (n *Owner) OnError(fn func(any)) {
	n.lock()
	n.errorListeners = append(n.errorListeners, fn)
	n.unlock()
}

func (n *Owner) tryHandlePanic(r any) bool {
	for owner := n; owner != nil; owner = owner.parent {
		owner.rlock()
		var listeners []func(any)
		if len(owner.errorListeners) > 0 {
			listeners = append(make([]func(any), 0, len(owner.errorListeners)), owner.errorListeners...)
		}
		owner.runlock()

		if len(listeners) > 0 {
			for _, fn := range listeners {
				fn(r)
			}
			return true
		}
	}
	return false
}

func (n *Owner) recover() {
	r := recover()
	if r == nil {
		return
	}
	if !n.tryHandlePanic(r) {
		panic(r)
	}
}

func (n *Owner) setContext(id uint64, value any) {
	n.lock()
	if n.context == nil {
		n.context = make(map[uint64]any)
	}
	n.context[id] = value
	n.unlock()
}

func (n *Owner) getContext(id uint64) (any, bool) {
	n.rlock()
	if n.context == nil {
		n.runlock()
		return nil, false
	}
	val, ok := n.context[id]
	n.runlock()
	return val, ok
}
