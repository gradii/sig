package internal

import (
	"iter"
	"sync"
	"sync/atomic"
)

type NodeFlags uint32

const (
	FlagNone        NodeFlags = 0
	FlagDirty       NodeFlags = 1 << 0
	FlagDisposed    NodeFlags = 1 << 1
	FlagLive        NodeFlags = 1 << 2
	FlagUnset       NodeFlags = 1 << 3
	FlagInFlight    NodeFlags = 1 << 4
	FlagAllowWrites NodeFlags = 1 << 5
	FlagAlwaysLive  NodeFlags = 1 << 6
	FlagIsEffect    NodeFlags = 1 << 7
	FlagEffectUser  NodeFlags = 1 << 8
	FlagComparable  NodeFlags = 1 << 9
)

type valueState uint8

const (
	stateUnset valueState = iota
	stateComputing
	stateValue
	stateErrored
)

const inlineLinkPoolSize = 2

type valueRecomputer interface {
	recomputeValue()
}

// Producer is the non-generic read-only upstream half of a reactive graph node.
// Lock hierarchy: Consumer.run -> Runtime.mu (live edges & heap) -> Producer.valMu (leaf value/version lock).
type Producer struct {
	rt    *Runtime
	valMu sync.RWMutex

	flags  uint32
	height int32

	version   uint64
	debugName string

	// Pointer to the Consumer half if this Producer is also a Consumer (Computed / LinkedSignal / Effect).
	consumer *Consumer

	// Doubly-linked list of LIVE consumers only (guarded by rt.lock()).
	consumersHead *DependencyLink
	consumersTail *DependencyLink
}

func (p *Producer) initProducer(r *Runtime, debugName string, selfConsumer *Consumer, initFlags NodeFlags) {
	p.rt = r
	p.debugName = debugName
	p.consumer = selfConsumer
	p.flags = uint32(initFlags)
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

func (p *Producer) loadFlags() NodeFlags {
	if p.rt.singleThreaded {
		return NodeFlags(p.flags)
	}
	return NodeFlags(atomic.LoadUint32(&p.flags))
}

func (p *Producer) HasFlag(flag NodeFlags) bool {
	return p.loadFlags()&flag != 0
}

func (p *Producer) AddFlag(flag NodeFlags) {
	if p.rt.singleThreaded {
		p.flags |= uint32(flag)
		return
	}
	atomic.OrUint32(&p.flags, uint32(flag))
}

func (p *Producer) RemoveFlag(flag NodeFlags) {
	if p.rt.singleThreaded {
		p.flags &^= uint32(flag)
		return
	}
	atomic.AndUint32(&p.flags, ^uint32(flag))
}

func (p *Producer) GetHeight() int {
	if p.rt.singleThreaded {
		return int(p.height)
	}
	return int(atomic.LoadInt32(&p.height))
}

func (p *Producer) SetHeight(h int) {
	if p.rt.singleThreaded {
		p.height = int32(h)
		return
	}
	atomic.StoreInt32(&p.height, int32(h))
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
	_              [0]atomic.Uint64
	lastCleanEpoch uint64
	dirtyGen       uint64 // guarded by rt.lock()

	Producer

	run reentrantMutex

	minHeight   int32
	inlineUsed  uint8
	state       valueState
	recomputing bool
	_           uint8

	// Forward dependency chain (owned by this Consumer under Consumer.run).
	producersHead *DependencyLink
	producersTail *DependencyLink

	// Inline zero-alloc link pool for the common <=2 dependencies case + recycled free list.
	inlineLinks [inlineLinkPoolSize]DependencyLink
	freeLinks   *DependencyLink

	// Lifecycle: lexicalParent is captured without allocation for Context/OnError lookup;
	// owner is allocated lazily for pure Computeds/LinkedSignals and eagerly for Effects.
	lexicalParent *Owner
	owner         *Owner

	// Non-nil only for EffectNode; Computed/LinkedSignal set recomputer instead.
	effect     *EffectNode
	recomputer valueRecomputer
}

func (c *Consumer) initConsumer(
	r *Runtime,
	debugName string,
	initFlags NodeFlags,
	effect *EffectNode,
	recomputer valueRecomputer,
) {
	c.Producer.initProducer(r, debugName, c, initFlags)
	c.effect = effect
	c.recomputer = recomputer

	if parentComp := r.CurrentComputation(); parentComp != nil {
		h := parentComp.GetHeight() + 1
		c.minHeight = int32(h)
		c.SetHeight(h)
	}

	if effect != nil {
		c.lexicalParent = r.CurrentOwner()
		c.owner = newConsumerOwner(r, c.lexicalParent, c)
	} else {
		c.lexicalParent = r.CurrentOwnerForLookup()
	}
}

// ensureOwner lazily materializes an Owner for a pure Computed/LinkedSignal only if code inside
// its derivation actually registers cleanups, contexts, or child Owners/Effects.
func (c *Consumer) ensureOwner() *Owner {
	if c.owner != nil {
		return c.owner
	}
	c.owner = newConsumerOwner(c.rt, c.lexicalParent, c)
	return c.owner
}

func (c *Consumer) runOwnerCleanups() {
	if c.owner == nil {
		return
	}
	gid, st := c.rt.tracker.enterUntracked()
	defer c.rt.tracker.leaveUntracked(gid, st)

	var firstUnhandled any
	c.owner.cleanupWith(&firstUnhandled)
	if firstUnhandled != nil {
		panic(firstUnhandled)
	}
}

func (c *Consumer) getLastCleanEpoch() uint64 {
	if c.rt.singleThreaded {
		return c.lastCleanEpoch
	}
	return atomic.LoadUint64(&c.lastCleanEpoch)
}

func (c *Consumer) setLastCleanEpoch(ep uint64) {
	if c.rt.singleThreaded {
		c.lastCleanEpoch = ep
		return
	}
	atomic.StoreUint64(&c.lastCleanEpoch, ep)
}

// isLiveLocked reports whether c requires push notifications. Caller must hold r.lock() (or be singleThreaded).
func (c *Consumer) isLiveLocked() bool {
	return c.HasFlag(FlagAlwaysLive) || c.consumersHead != nil
}

func (c *Consumer) allocLink(dep *Producer, ver uint64, next *DependencyLink) *DependencyLink {
	var link *DependencyLink
	if c.freeLinks != nil {
		link = c.freeLinks
		c.freeLinks = link.nextDep
	} else if int(c.inlineUsed) < len(c.inlineLinks) {
		link = &c.inlineLinks[c.inlineUsed]
		c.inlineUsed++
	} else {
		link = &DependencyLink{}
	}
	link.dep = dep
	link.sub = c
	link.depVersion = ver
	link.nextDep = next
	link.prevSub = nil
	link.nextSub = nil
	return link
}

func (c *Consumer) recycleLink(link *DependencyLink) {
	link.dep = nil
	link.sub = nil
	link.depVersion = 0
	link.prevSub = nil
	link.nextSub = nil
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

// resetBeforeComputation prepares c for incremental dependency rebuilding.
// Caller must hold c.run.
func (c *Consumer) resetBeforeComputation() {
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
			if cur.isInLiveLocked() {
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
	maxH := int(c.minHeight)
	for link := c.producersHead; link != nil; link = link.nextDep {
		if h := link.dep.GetHeight() + 1; h > maxH {
			maxH = h
		}
	}
	if maxH < c.GetHeight() {
		r.lock()
		c.SetHeight(maxH)
		if c.effect != nil {
			r.heap.Rebucket(c.effect, maxH)
		}
		r.unlock()
	}
}

// producerAccessed records p as a dependency of the active consumer if tracking is enabled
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
			return
		}
	}

	// Deduplicate non-consecutive repeated reads (e.g. a, b, a) within the confirmed prefix
	// [producersHead .. prevLink] of the current computation run.
	if prevLink != nil {
		for cur := consumer.producersHead; ; cur = cur.nextDep {
			if cur.dep == p {
				return
			}
			if cur == prevLink || cur.nextDep == nil {
				break
			}
		}
	}

	newLink := consumer.allocLink(p, p.Version(), nextLink)
	consumer.producersTail = newLink
	if prevLink != nil {
		prevLink.nextDep = newLink
	} else {
		consumer.producersHead = newLink
	}

	hasCycle := false
	r.lock()
	if !r.isDisposedLocked() && !consumer.HasFlag(FlagDisposed) {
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
		if newLink.isInLiveLocked() {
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
	flags := c.loadFlags()
	if flags&FlagDisposed != 0 || r.isDisposed() {
		return
	}

	// Lock-free, GID-free clean fast path: if c is initialized, not dirty, and not currently
	// recomputing, it cannot be in an active self-cycle on this goroutine either.
	if flags&(FlagDirty|FlagUnset|FlagInFlight) == 0 {
		if flags&FlagLive != 0 || c.getLastCleanEpoch() == r.Epoch() {
			return
		}
	}

	if r.tracker.IsComputing(c) {
		panic("sig: Detected cycle in computations.")
	}

	c.run.lock(r.singleThreaded)
	defer c.run.unlock(r.singleThreaded)

	flags = c.loadFlags()
	if flags&FlagDisposed != 0 || r.isDisposed() {
		return
	}

	r.lock()
	flags = c.loadFlags()
	live := c.isLiveLocked()
	startGen := c.dirtyGen
	startEpoch := r.Epoch()
	r.unlock()

	mustRecompute := flags&FlagUnset != 0
	dirty := flags&FlagDirty != 0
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

	c.AddFlag(FlagInFlight)
	defer c.RemoveFlag(FlagInFlight)

	r.lock()
	startGen = c.dirtyGen
	startEpoch = r.Epoch()
	c.RemoveFlag(FlagDirty)
	r.unlock()

	c.recomputer.recomputeValue()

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
	if c.effect != nil {
		r.heap.Remove(c.effect)
	}
	for link := c.producersHead; link != nil; link = link.nextDep {
		if link.isInLiveLocked() {
			r.producerRemoveLiveConsumerLinkLocked(link)
		}
	}
	r.unlock()

	// Nullify all link and lifecycle fields so GC can collect both destroyed watchers and detached producers.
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
	c.effect = nil
	c.recomputer = nil
	c.owner = nil
	c.lexicalParent = nil
	clear(c.inlineLinks[:])
}
