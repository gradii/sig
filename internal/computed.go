package internal

import (
	"iter"
	"sync"
	"sync/atomic"
)

const inlineDepDedupLimit = 16

type depSnapshot struct {
	dep     *Signal
	version uint64
}

type Computed struct {
	*Owner
	*Signal

	mu sync.RWMutex

	isEffect      bool
	effectType    EffectType
	inEffectQueue bool // guarded by rt.lock()

	initialized bool
	hasValue    bool
	inFlight    atomic.Int32
	computeSeq  uint64 // guarded by Owner.run
	dirtyGen    uint64 // guarded by rt.lock()

	depsHead  *DependencyLink
	depsCount int
	depsSet   map[*Signal]struct{} // lazily allocated when depsCount > inlineDepDedupLimit

	compute func(*Computed) any
}

func (r *Runtime) NewComputed(compute func(*Computed) any, predicate func(a, b any) bool) *Computed {
	sig := r.NewSignal(nil, predicate)
	c := &Computed{
		Owner:   r.newOwner(true),
		Signal:  sig,
		compute: compute,
	}
	sig.computed = c

	c.OnDispose(func() {
		c.AddFlag(FlagDisposed)
		r.removeFromHeap(c)
		c.ClearDeps()
	})

	if !r.isDisposed() {
		c.Owner.run.lock(r.singleThreaded)
		c.recomputeLockedOwner(true)
		c.Owner.run.unlock(r.singleThreaded)
	}

	return c
}

func (c *Computed) lock() {
	if !c.Owner.rt.singleThreaded {
		c.mu.Lock()
	}
}

func (c *Computed) unlock() {
	if !c.Owner.rt.singleThreaded {
		c.mu.Unlock()
	}
}

func (c *Computed) rlock() {
	if !c.Owner.rt.singleThreaded {
		c.mu.RLock()
	}
}

func (c *Computed) runlock() {
	if !c.Owner.rt.singleThreaded {
		c.mu.RUnlock()
	}
}

// Read pulls any pending upstream updates first (without tracking internal pull reads into
// the caller) and then records the dependency on c.Signal.
func (c *Computed) Read() any {
	r := c.Owner.rt
	if r.tracker.IsComputing(c) {
		panic("sig: cyclic dependency detected")
	}
	if !c.HasFlag(FlagDisposed) && (c.HasFlag(FlagDirty|FlagCheck) || c.inFlight.Load() > 0) {
		c.pull()
	}
	r.tracker.Track(c.Signal)
	return c.Signal.Value()
}

func (c *Computed) pull() {
	r := c.Owner.rt
	if r.isDisposed() {
		return
	}

	c.Owner.run.lock(r.singleThreaded)
	defer c.Owner.run.unlock(r.singleThreaded)

	r.lock()
	if r.disposed || c.HasFlag(FlagDisposed) {
		r.unlock()
		return
	}
	isDirty := c.HasFlag(FlagDirty)
	isCheck := c.HasFlag(FlagCheck)
	startGen := c.dirtyGen
	r.unlock()

	if !isDirty && !isCheck {
		return
	}

	if isDirty {
		c.recomputeLockedOwner(false)
		return
	}

	// FlagCheck-only: validate upstream dependencies in topological order.
	var snapBuf [inlineDepDedupLimit]depSnapshot
	snaps := snapBuf[:0]
	c.rlock()
	for link := c.depsHead; link != nil; link = link.nextDep {
		snaps = append(snaps, depSnapshot{
			dep:     link.dep,
			version: link.depVersion,
		})
	}
	c.runlock()

	for _, snap := range snaps {
		up := snap.dep.computed
		if up != nil && r.tracker.IsComputing(up) {
			panic("sig: cyclic dependency detected")
		}
		if up != nil && !up.HasFlag(FlagDisposed) && up.HasFlag(FlagDirty|FlagCheck) {
			up.pull()
		}
		if snap.dep.Version() != snap.version || c.HasFlag(FlagDirty) {
			c.recomputeLockedOwner(false)
			return
		}
	}

	r.lock()
	if !c.HasFlag(FlagDirty) && c.dirtyGen == startGen {
		c.RemoveFlag(FlagCheck)
	}
	needRecompute := !r.disposed && !c.HasFlag(FlagDisposed) && c.HasFlag(FlagDirty)
	r.unlock()

	if needRecompute {
		c.recomputeLockedOwner(false)
	}
}

// recomputeLockedOwner executes a Computed node's recomputation. Caller must hold c.Owner.run.
func (c *Computed) recomputeLockedOwner(isInitial bool) {
	r := c.Owner.rt

	c.inFlight.Add(1)
	defer c.inFlight.Add(-1)

	r.lock()
	if r.disposed || c.HasFlag(FlagDisposed) {
		r.unlock()
		return
	}
	startGen := c.dirtyGen
	r.heap.Remove(c)
	c.RemoveFlag(FlagDirty | FlagCheck)
	r.unlock()

	c.computeSeq++
	mySeq := c.computeSeq

	c.Signal.rlock()
	oldVal := c.Signal.value
	pred := c.Signal.predicate
	c.Signal.runlock()

	c.lock()
	hadValue := c.hasValue
	shouldCleanup := c.initialized
	c.initialized = true
	c.unlock()

	var newVal any
	computedOK := false

	r.tracker.RunWithComputation(c, func() {
		r.tracker.RunUntracked(func() {
			if shouldCleanup {
				var firstUnhandled any
				c.cleanupWith(&firstUnhandled)
				c.ClearDeps()
				if firstUnhandled != nil {
					panic(firstUnhandled)
				}
			} else {
				c.DisposeChildren()
				c.ClearDeps()
			}
		})

		newVal = c.compute(c)
		computedOK = true
	})

	// If a re-entrant self-invalidation already ran a newer computation synchronously, do not overwrite it.
	if c.computeSeq != mySeq {
		return
	}

	if !computedOK {
		r.lock()
		if !r.disposed && !c.HasFlag(FlagDisposed) && c.dirtyGen != startGen {
			c.AddFlag(FlagDirty)
			r.heap.Insert(c)
			r.scheduled = true
		}
		r.unlock()
		return
	}

	changed := false
	if !hadValue {
		c.lock()
		c.hasValue = true
		c.unlock()

		c.Signal.lock()
		c.Signal.value = newVal
		c.Signal.version++
		c.Signal.unlock()

		changed = !isInitial
	} else if !pred(oldVal, newVal) {
		c.Signal.lock()
		c.Signal.value = newVal
		c.Signal.version++
		c.Signal.unlock()

		changed = true
	}

	r.lock()
	if !r.disposed && !c.HasFlag(FlagDisposed) {
		if changed {
			r.propagateSignalChangeLocked(c.Signal)
			r.scheduled = true
		}
		if c.dirtyGen != startGen {
			c.AddFlag(FlagDirty)
			r.heap.Insert(c)
			r.scheduled = true
		}
	}
	r.unlock()
}

// Link creates a deduplicated bidirectional dependency link between sub (subscriber) and dep (dependency).
func (c *Computed) Link(sub *Computed, dep *Signal) {
	if dep.computed == sub {
		panic("sig: cyclic dependency detected")
	}

	sub.lock()
	if sub.HasFlag(FlagDisposed) {
		sub.unlock()
		return
	}

	if sub.depsHead != nil && sub.depsHead.prevDep.dep == dep {
		sub.unlock()
		return
	}

	if sub.depsSet != nil {
		if _, exists := sub.depsSet[dep]; exists {
			sub.unlock()
			return
		}
	} else {
		for cur := sub.depsHead; cur != nil; cur = cur.nextDep {
			if cur.dep == dep {
				sub.unlock()
				return
			}
		}
	}

	if sub.depsCount == inlineDepDedupLimit && sub.depsSet == nil {
		sub.depsSet = make(map[*Signal]struct{}, inlineDepDedupLimit*2)
		for cur := sub.depsHead; cur != nil; cur = cur.nextDep {
			sub.depsSet[cur.dep] = struct{}{}
		}
	}
	if sub.depsSet != nil {
		sub.depsSet[dep] = struct{}{}
	}

	link := &DependencyLink{dep: dep, sub: sub}
	sub.addDepLink(link)
	sub.depsCount++

	// Lock order c.mu -> s.mu (never nested with r.mu) closes any race window with ClearDeps.
	dep.lock()
	link.depVersion = dep.version
	dep.addSubLink(link)
	dep.unlock()

	sub.unlock()

	if dep.GetHeight()+1 > sub.GetHeight() {
		r := sub.Owner.rt
		hasCycle := false
		r.lock()
		if !r.disposed && !sub.HasFlag(FlagDisposed) {
			hasCycle = r.relaxHeightsLocked(dep, sub)
		}
		r.unlock()
		if hasCycle {
			sub.removeDepLink(link)
			dep.removeSubLink(link)
			panic("sig: cyclic dependency detected")
		}
	}
}

func (c *Computed) Deps() iter.Seq[*Signal] {
	return func(yield func(*Signal) bool) {
		c.rlock()
		var snapshot []*Signal
		for link := c.depsHead; link != nil; link = link.nextDep {
			snapshot = append(snapshot, link.dep)
		}
		c.runlock()

		for _, dep := range snapshot {
			if !yield(dep) {
				return
			}
		}
	}
}

func (c *Computed) ClearDeps() {
	c.lock()
	if c.depsHead == nil {
		c.depsCount = 0
		if c.depsSet != nil {
			clear(c.depsSet)
		}
		c.unlock()
		return
	}

	var stackBuf [inlineDepDedupLimit]*DependencyLink
	links := stackBuf[:0]
	for link := c.depsHead; link != nil; link = link.nextDep {
		links = append(links, link)
	}
	c.depsHead = nil
	c.depsCount = 0
	if c.depsSet != nil {
		clear(c.depsSet)
	}
	c.unlock()

	for _, link := range links {
		link.dep.removeSubLink(link)
	}
}

func (c *Computed) addDepLink(link *DependencyLink) {
	if c.depsHead == nil {
		c.depsHead = link
		link.prevDep = link // tail stored on head.prevDep
		link.nextDep = nil
	} else {
		tail := c.depsHead.prevDep
		tail.nextDep = link
		link.prevDep = tail
		link.nextDep = nil
		c.depsHead.prevDep = link
	}
}

func (c *Computed) removeDepLink(link *DependencyLink) {
	c.lock()
	defer c.unlock()

	if link.prevDep == nil {
		return
	}
	if c.depsSet != nil {
		delete(c.depsSet, link.dep)
	}
	if c.depsCount > 0 {
		c.depsCount--
	}

	if link.prevDep == link {
		c.depsHead = nil
		link.prevDep = nil
		link.nextDep = nil
		return
	}

	if link == c.depsHead {
		c.depsHead = link.nextDep
	} else {
		link.prevDep.nextDep = link.nextDep
	}

	if link.nextDep != nil {
		link.nextDep.prevDep = link.prevDep
	} else if c.depsHead != nil {
		c.depsHead.prevDep = link.prevDep
	}

	link.prevDep = nil
	link.nextDep = nil
}
