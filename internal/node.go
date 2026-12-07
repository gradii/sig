package internal

import (
	"iter"
	"sync"
	"sync/atomic"
)

type NodeFlags uint32

const (
	FlagNone     NodeFlags = 0
	FlagDirty    NodeFlags = 1 << 0
	FlagInHeap   NodeFlags = 1 << 1
	FlagDisposed NodeFlags = 1 << 2
)

const inlineLinkPoolSize = 4

// Producer is the non-generic read-only upstream half of a reactive graph node.
// Lock hierarchy: Consumer.run -> Runtime.mu (live edges & heap) -> Producer.valMu (leaf value/version lock).
type Producer struct {
	rt    *Runtime
	valMu sync.RWMutex

	flagsAtom  atomic.Uint32
	flagsST    NodeFlags
	heightAtom atomic.Int32
	heightST   int

	version   uint64
	debugName string

	// Pointer to the Consumer half if this Producer is also a Consumer (Computed / LinkedSignal).
	consumer *Consumer

	// Doubly-linked list of LIVE consumers only (guarded by rt.lock()).
	consumersHead *DependencyLink
	consumersTail *DependencyLink
}

func (p *Producer) initProducer(r *Runtime, debugName string, selfConsumer *Consumer) {
	p.rt = r
	p.debugName = debugName
	p.consumer = selfConsumer
}

func (p *Producer) valLock() {
	if !p.rt.singleThreaded {
		p.valMu.Lock()
	}
}

func (p *Producer) valUnlock() {
	if !p.rt.singleThreaded {
		p.valMu.Unlock()
	}
}

func (p *Producer) valRLock() {
	if !p.rt.singleThreaded {
		p.valMu.RLock()
	}
}

func (p *Producer) valRUnlock() {
	if !p.rt.singleThreaded {
		p.valMu.RUnlock()
	}
}

func (p *Producer) HasFlag(flag NodeFlags) bool {
	if p.rt.singleThreaded {
		return p.flagsST&flag != 0
	}
	return NodeFlags(p.flagsAtom.Load())&flag != 0
}

func (p *Producer) AddFlag(flag NodeFlags) {
	if p.rt.singleThreaded {
		p.flagsST |= flag
		return
	}
	for {
		old := p.flagsAtom.Load()
		next := old | uint32(flag)
		if old == next || p.flagsAtom.CompareAndSwap(old, next) {
			return
		}
	}
}

func (p *Producer) RemoveFlag(flag NodeFlags) {
	if p.rt.singleThreaded {
		p.flagsST &^= flag
		return
	}
	for {
		old := p.flagsAtom.Load()
		next := old &^ uint32(flag)
		if old == next || p.flagsAtom.CompareAndSwap(old, next) {
			return
		}
	}
}

func (p *Producer) GetHeight() int {
	if p.rt.singleThreaded {
		return p.heightST
	}
	return int(p.heightAtom.Load())
}

func (p *Producer) SetHeight(h int) {
	if p.rt.singleThreaded {
		p.heightST = h
		return
	}
	p.heightAtom.Store(int32(h))
}

func (p *Producer) Version() uint64 {
	p.valRLock()
	v := p.version
	p.valRUnlock()
	return v
}

// ForceIncrementVersion increments the producer's version without changing epoch (for white-box testing).
func (p *Producer) ForceIncrementVersion() {
	p.valLock()
	p.version++
	p.valUnlock()
}

func (p *Producer) DebugName() string {
	return p.debugName
}

func (p *Producer) LiveSubs() iter.Seq[*Consumer] {
	return func(yield func(*Consumer) bool) {
		p.rt.lock()
		var snapshot []*Consumer
		for link := p.consumersHead; link != nil; link = link.nextSub {
			snapshot = append(snapshot, link.sub)
		}
		p.rt.unlock()

		for _, sub := range snapshot {
			if !yield(sub) {
				return
			}
		}
	}
}

// Consumer is the non-generic downstream half of a reactive node (Computed, LinkedSignal, Effect).
type Consumer struct {
	Producer

	run reentrantMutex

	allowSignalWrites bool
	alwaysLive        bool
	isEffect          bool
	effectType        EffectType
	inEffectQueue     bool // guarded by rt.lock()

	recomputing        bool
	initialized        bool
	inFlight           atomic.Int32
	minHeight          int
	lastCleanEpochAtom atomic.Uint64
	lastCleanEpochST   uint64
	dirtyGen           uint64 // guarded by rt.lock()

	// Forward dependency chain (owned by this Consumer under Consumer.run).
	producersHead *DependencyLink
	producersTail *DependencyLink

	// Inline zero-alloc link pool for the common <=4 dependencies case + recycled free list.
	inlineLinks [inlineLinkPoolSize]DependencyLink
	inlineUsed  uint8
	freeLinks   *DependencyLink

	// Intrusive heap entry for zero-alloc scheduling in PriorityHeap.
	heapEntry heapNode

	// Lifecycle: lexicalParent is captured without allocation for Context/OnError lookup;
	// owner is allocated lazily for pure Computeds/LinkedSignals and eagerly for Effects.
	lexicalParent *Owner
	owner         *Owner

	// Type-specific hooks bound at construction (method values or stateless function pointers).
	mustRecomputeFn  func() bool
	recomputeValueFn func()
	runEffectFn      func()
}

func (c *Consumer) initConsumer(
	r *Runtime,
	debugName string,
	allowSignalWrites bool,
	alwaysLive bool,
	isEffect bool,
	effectType EffectType,
) {
	c.Producer.initProducer(r, debugName, c)
	c.allowSignalWrites = allowSignalWrites
	c.alwaysLive = alwaysLive
	c.isEffect = isEffect
	c.effectType = effectType
	c.lexicalParent = r.CurrentOwner()

	if parentComp := r.CurrentComputation(); parentComp != nil {
		c.minHeight = parentComp.GetHeight() + 1
		c.SetHeight(c.minHeight)
	}

	if isEffect {
		parent := c.lexicalParent
		if parent == nil && r.rootOwner != nil {
			parent = r.rootOwner
		}
		o := &Owner{
			rt:         r,
			isComputed: true,
			parent:     parent,
		}
		if parent != nil {
			parent.AddChild(o)
		}
		c.owner = o
		o.OnDispose(func() {
			c.destroy()
		})
	}
}

// ensureOwner lazily materializes an Owner for a pure Computed/LinkedSignal only if code inside
// its derivation actually registers cleanups, contexts, or child Owners/Effects.
func (c *Consumer) ensureOwner() *Owner {
	if c.owner != nil {
		return c.owner
	}
	r := c.rt
	parent := c.lexicalParent
	if parent == nil && r.rootOwner != nil {
		parent = r.rootOwner
	}
	o := &Owner{
		rt:         r,
		isComputed: true,
		parent:     parent,
	}
	if parent != nil {
		parent.AddChild(o)
	}
	c.owner = o
	o.OnDispose(func() {
		c.destroy()
	})
	return o
}

func (c *Consumer) getLastCleanEpoch() uint64 {
	if c.rt.singleThreaded {
		return c.lastCleanEpochST
	}
	return c.lastCleanEpochAtom.Load()
}

func (c *Consumer) setLastCleanEpoch(ep uint64) {
	if c.rt.singleThreaded {
		c.lastCleanEpochST = ep
		return
	}
	c.lastCleanEpochAtom.Store(ep)
}

// isLiveLocked reports whether c requires push notifications. Caller must hold r.lock() (or be singleThreaded).
func (c *Consumer) isLiveLocked() bool {
	return c.alwaysLive || c.consumersHead != nil
}

func (c *Consumer) isLiveApprox() bool {
	if c.alwaysLive {
		return true
	}
	c.rt.lock()
	live := c.consumersHead != nil
	c.rt.unlock()
	return live
}

func (c *Consumer) allocLink(dep *Producer, ver, epoch uint64, next *DependencyLink) *DependencyLink {
	var link *DependencyLink
	if c.freeLinks != nil {
		link = c.freeLinks
		c.freeLinks = link.nextDep
	} else if int(c.inlineUsed) < len(c.inlineLinks) {
		link = &c.inlineLinks[c.inlineUsed]
		link.isInline = true
		c.inlineUsed++
	} else {
		link = &DependencyLink{}
	}
	link.dep = dep
	link.sub = c
	link.depVersion = ver
	link.knownValidAtEpoch = epoch
	link.nextDep = next
	link.prevSub = nil
	link.nextSub = nil
	link.inLive = false
	return link
}

func (c *Consumer) recycleLink(link *DependencyLink) {
	link.dep = nil
	link.sub = nil
	link.depVersion = 0
	link.knownValidAtEpoch = 0
	link.prevSub = nil
	link.nextSub = nil
	link.inLive = false
	link.nextDep = c.freeLinks
	c.freeLinks = link
}

func (c *Consumer) Deps() iter.Seq[*Producer] {
	return func(yield func(*Producer) bool) {
		c.run.lock(c.rt.singleThreaded)
		var snapshot []*Producer
		for link := c.producersHead; link != nil; link = link.nextDep {
			snapshot = append(snapshot, link.dep)
		}
		c.run.unlock(c.rt.singleThreaded)

		for _, dep := range snapshot {
			if !yield(dep) {
				return
			}
		}
	}
}

// resetBeforeComputation prepares c for incremental dependency rebuilding (Angular's resetConsumerBeforeComputation).
// Caller must hold c.run.
func (c *Consumer) resetBeforeComputation() {
	epoch := c.rt.Epoch()
	if c.producersTail != nil && c.producersTail.knownValidAtEpoch == epoch {
		for link := c.producersHead; link != nil; link = link.nextDep {
			link.knownValidAtEpoch = 0
		}
	}
	c.producersTail = nil
	c.recomputing = true
}

// finalizeAfterComputation truncates and detaches any stale trailing dependencies that were not
// accessed during the just-finished computation (Angular's finalizeConsumerAfterComputation).
// Caller must hold c.run.
func (c *Consumer) finalizeAfterComputation() {
	c.recomputing = false

	tail := c.producersTail
	var toRemove *DependencyLink
	if tail != nil {
		toRemove = tail.nextDep
		tail.nextDep = nil
	} else {
		toRemove = c.producersHead
		c.producersHead = nil
	}

	if toRemove == nil {
		return
	}

	r := c.rt
	r.lock()
	if c.isLiveLocked() {
		for cur := toRemove; cur != nil; cur = cur.nextDep {
			if cur.inLive {
				r.producerRemoveLiveConsumerLinkLocked(cur)
			}
		}
	}
	r.unlock()

	for cur := toRemove; cur != nil; {
		next := cur.nextDep
		c.recycleLink(cur)
		cur = next
	}

	// Recompute base height if dependencies shrank.
	maxH := c.minHeight
	for link := c.producersHead; link != nil; link = link.nextDep {
		if h := link.dep.GetHeight() + 1; h > maxH {
			maxH = h
		}
	}
	if maxH < c.GetHeight() {
		r.lock()
		c.SetHeight(maxH)
		r.heap.Rebucket(c, maxH)
		r.unlock()
	}
}

// producerAccessed records dep as a dependency of the active consumer if tracking is enabled
// (Angular's producerAccessed in graph.ts).
func (p *Producer) producerAccessed() {
	r := p.rt
	st := r.peekScope()
	if st == nil || st.currentConsumer == nil || st.untrackedDepth > 0 {
		return
	}

	consumer := st.currentConsumer
	if p.consumer == consumer {
		panic("sig: Detected cycle in computations.")
	}
	if consumer.HasFlag(FlagDisposed) {
		return
	}

	prevLink := consumer.producersTail
	if prevLink != nil && prevLink.dep == p {
		return
	}

	epoch := r.Epoch()
	var nextLink *DependencyLink
	if consumer.recomputing {
		if prevLink != nil {
			nextLink = prevLink.nextDep
		} else {
			nextLink = consumer.producersHead
		}
		if nextLink != nil && nextLink.dep == p {
			consumer.producersTail = nextLink
			nextLink.depVersion = p.Version()
			nextLink.knownValidAtEpoch = epoch
			return
		}
	}

	// Deduplicate non-consecutive repeated reads (e.g. a, b, a) within the confirmed prefix [producersHead .. producersTail].
	if prevLink != nil {
		for cur := consumer.producersHead; ; cur = cur.nextDep {
			if cur.dep == p && (!consumer.recomputing || cur.knownValidAtEpoch == epoch) {
				return
			}
			if cur == prevLink || cur.nextDep == nil {
				break
			}
		}
	}

	newLink := consumer.allocLink(p, p.Version(), epoch, nextLink)
	consumer.producersTail = newLink
	if prevLink != nil {
		prevLink.nextDep = newLink
	} else {
		consumer.producersHead = newLink
	}

	hasCycle := false
	r.lock()
	if !r.disposed && !consumer.HasFlag(FlagDisposed) {
		if consumer.isLiveLocked() {
			r.producerAddLiveConsumerLocked(p, newLink)
			if p.GetHeight()+1 > consumer.GetHeight() {
				hasCycle = r.relaxHeightsLocked(p, consumer)
			}
		} else if h := p.GetHeight() + 1; h > consumer.GetHeight() {
			consumer.SetHeight(h)
		}
	}
	r.unlock()

	if hasCycle {
		// Roll back the cyclic link immediately so the graph stays strictly acyclic.
		if prevLink != nil {
			prevLink.nextDep = nextLink
		} else {
			consumer.producersHead = nextLink
		}
		consumer.producersTail = prevLink
		r.lock()
		if newLink.inLive {
			r.producerRemoveLiveConsumerLinkLocked(newLink)
		}
		r.unlock()
		consumer.recycleLink(newLink)
		panic("sig: Detected cycle in computations.")
	}
}

// updateValueVersion ensures c's value and version are up to date (Angular's producerUpdateValueVersion).
func (c *Consumer) updateValueVersion() {
	r := c.rt
	if r.isDisposed() || c.HasFlag(FlagDisposed) {
		return
	}
	if r.tracker.IsComputing(c) {
		panic("sig: Detected cycle in computations.")
	}

	inFlight := c.inFlight.Load() > 0
	dirty := c.HasFlag(FlagDirty)
	mustRecompute := c.mustRecomputeFn != nil && c.mustRecomputeFn()

	if !inFlight && !dirty && !mustRecompute {
		if c.isLiveApprox() {
			return
		}
		if c.getLastCleanEpoch() == r.Epoch() {
			return
		}
	}

	c.run.lock(r.singleThreaded)
	defer c.run.unlock(r.singleThreaded)

	if r.isDisposed() || c.HasFlag(FlagDisposed) {
		return
	}

	r.lock()
	live := c.isLiveLocked()
	dirty = c.HasFlag(FlagDirty)
	startGen := c.dirtyGen
	startEpoch := r.Epoch()
	r.unlock()

	mustRecompute = c.mustRecomputeFn != nil && c.mustRecomputeFn()
	if !dirty && !mustRecompute {
		if live || c.getLastCleanEpoch() == startEpoch {
			return
		}
	}

	if !mustRecompute && !c.pollProducersForChangeLockedOwner() {
		r.lock()
		if c.dirtyGen == startGen {
			c.RemoveFlag(FlagDirty)
			c.setLastCleanEpoch(startEpoch)
		}
		r.unlock()
		return
	}

	c.inFlight.Add(1)
	defer c.inFlight.Add(-1)

	r.lock()
	startGen = c.dirtyGen
	startEpoch = r.Epoch()
	c.RemoveFlag(FlagDirty)
	r.unlock()

	c.recomputeValueFn()

	r.lock()
	if c.dirtyGen == startGen && !c.HasFlag(FlagDirty) {
		c.setLastCleanEpoch(startEpoch)
	}
	r.unlock()
}

// pollProducersForChangeLockedOwner checks whether any upstream dependency changed version since
// c last read it (Angular's consumerPollProducersForChange). Caller must hold c.run.
func (c *Consumer) pollProducersForChangeLockedOwner() bool {
	r := c.rt
	for link := c.producersHead; link != nil; link = link.nextDep {
		prod := link.dep
		seenVersion := link.depVersion

		if seenVersion != prod.Version() {
			return true
		}

		if up := prod.consumer; up != nil {
			if r.tracker.IsComputing(up) {
				panic("sig: Detected cycle in computations.")
			}
			up.updateValueVersion()
			if seenVersion != prod.Version() {
				return true
			}
		}
	}
	return false
}

// destroy disconnects c from all upstream live lists, clears all forward/pool references for GC,
// and marks c permanently disposed.
func (c *Consumer) destroy() {
	r := c.rt
	c.run.lock(r.singleThreaded)
	defer c.run.unlock(r.singleThreaded)

	if c.HasFlag(FlagDisposed) {
		return
	}
	c.AddFlag(FlagDisposed)

	r.lock()
	r.heap.Remove(c)
	for link := c.producersHead; link != nil; link = link.nextDep {
		if link.inLive {
			r.producerRemoveLiveConsumerLinkLocked(link)
		}
	}
	r.unlock()

	// Nullify all link fields so GC can collect both destroyed watchers and detached producers.
	for link := c.producersHead; link != nil; {
		next := link.nextDep
		link.dep = nil
		link.sub = nil
		link.nextDep = nil
		link.prevSub = nil
		link.nextSub = nil
		link = next
	}
	c.producersHead = nil
	c.producersTail = nil
	c.freeLinks = nil
	clear(c.inlineLinks[:])
}
