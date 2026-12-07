package internal

import (
	"errors"
	"sync"
	"sync/atomic"
)

const maxFlushIterations = 100_000

type RuntimeConfig struct {
	SingleThreaded bool
	OnSchedule     func(flush func())
	IsDefault      bool
}

type scopeState struct {
	currentOwner      *Owner
	lazyOwnerConsumer *Consumer
	currentConsumer   *Consumer
	untrackedDepth    int // 0 means tracking enabled
	batchDepth        int
	batchDirty        bool
	computingStack    []*Consumer
	stackBuf          [4]*Consumer
}

type goroutineScope struct {
	scopeState
	refCount int
}

var goroutineScopePool = sync.Pool{
	New: func() any {
		gs := &goroutineScope{}
		gs.computingStack = gs.stackBuf[:0]
		return gs
	},
}

type Runtime struct {
	_     [0]atomic.Uint64
	epoch uint64 // offset 0 for guaranteed 64-bit atomic alignment on 32-bit targets

	mu             sync.Mutex
	flushCond      *sync.Cond
	onSchedule     func(flush func())
	flushingGID    int64
	flushEpoch     uint64
	disposed       uint32
	singleThreaded bool
	isDefault      bool
	scheduled      bool
	flushing       bool
	dispatchPending bool

	rootOwner *Owner
	tracker   Tracker

	heap               PriorityHeap
	effectQueue        EffectQueue
	settledQueue       SettledQueue
	userSettledQueue   SettledQueue
	renderSettledQueue SettledQueue

	// Used directly without locking or GID lookups when singleThreaded == true.
	stScope scopeState

	// Per-goroutine execution scopes when singleThreaded == false.
	scopesMu     sync.RWMutex
	scopes       map[int64]*goroutineScope
	scopesPeak   int
	activeScopes atomic.Int32
}

var defaultRuntime = NewRuntimeWithConfig(RuntimeConfig{IsDefault: true})

func DefaultRuntime() *Runtime {
	return defaultRuntime
}

func NewRuntime() *Runtime {
	return NewRuntimeWithConfig(RuntimeConfig{})
}

func NewRuntimeWithConfig(cfg RuntimeConfig) *Runtime {
	r := &Runtime{
		epoch:          1,
		singleThreaded: cfg.SingleThreaded,
		isDefault:      cfg.IsDefault,
		onSchedule:     cfg.OnSchedule,
	}
	r.tracker.rt = r
	r.heap.nodes = r.heap.inlineBuckets[:]
	r.stScope.computingStack = r.stScope.stackBuf[:0]
	if !cfg.SingleThreaded {
		r.flushCond = sync.NewCond(&r.mu)
	}
	if !cfg.IsDefault {
		r.rootOwner = newRootOwner(r)
	}
	return r
}

func (r *Runtime) Epoch() uint64 {
	if r.singleThreaded {
		return r.epoch
	}
	return atomic.LoadUint64(&r.epoch)
}

func (r *Runtime) IncrementEpoch() uint64 {
	if r.singleThreaded {
		r.epoch++
		return r.epoch
	}
	return atomic.AddUint64(&r.epoch, 1)
}

func (r *Runtime) AssertWritesAllowed() {
	if !r.tracker.UpdatesAllowed() {
		panic("sig: cannot write to signals within a computed derivation")
	}
}

func (r *Runtime) Tracker() *Tracker {
	return &r.tracker
}

func (r *Runtime) Untrack(fn func()) {
	if r.isDisposed() {
		return
	}
	r.tracker.RunUntracked(fn)
}

func (r *Runtime) lock() {
	if !r.singleThreaded {
		r.mu.Lock()
	}
}

func (r *Runtime) unlock() {
	if !r.singleThreaded {
		r.mu.Unlock()
	}
}

func (r *Runtime) isDisposed() bool {
	if r.singleThreaded {
		return r.disposed != 0
	}
	return atomic.LoadUint32(&r.disposed) != 0
}

func (r *Runtime) isDisposedLocked() bool {
	return r.disposed != 0
}

func (r *Runtime) IsDisposed() bool {
	return r.isDisposed()
}

func (r *Runtime) IsSingleThreaded() bool {
	return r.singleThreaded
}

func (r *Runtime) enterScope() (int64, *scopeState) {
	if r.singleThreaded {
		return 0, &r.stScope
	}
	gid := getGID()
	r.scopesMu.Lock()
	if r.scopes == nil {
		r.scopes = make(map[int64]*goroutineScope)
	}
	gs, ok := r.scopes[gid]
	if !ok {
		gs = goroutineScopePool.Get().(*goroutineScope)
		r.scopes[gid] = gs
		r.activeScopes.Add(1)
		if len(r.scopes) > r.scopesPeak {
			r.scopesPeak = len(r.scopes)
		}
	}
	gs.refCount++
	r.scopesMu.Unlock()
	return gid, &gs.scopeState
}

func (r *Runtime) leaveScope(gid int64) {
	if r.singleThreaded {
		return
	}
	var recycle *goroutineScope
	r.scopesMu.Lock()
	if gs, ok := r.scopes[gid]; ok {
		gs.refCount--
		if gs.refCount <= 0 {
			delete(r.scopes, gid)
			r.activeScopes.Add(-1)
			if len(r.scopes) == 0 && r.scopesPeak > 64 {
				r.scopes = nil
				r.scopesPeak = 0
			}
			recycle = gs
		}
	}
	r.scopesMu.Unlock()

	if recycle != nil {
		recycle.currentOwner = nil
		recycle.lazyOwnerConsumer = nil
		recycle.currentConsumer = nil
		recycle.untrackedDepth = 0
		recycle.batchDepth = 0
		recycle.batchDirty = false
		clear(recycle.computingStack)
		clear(recycle.stackBuf[:])
		recycle.computingStack = recycle.stackBuf[:0]
		recycle.refCount = 0
		goroutineScopePool.Put(recycle)
	}
}

func (r *Runtime) peekScope() *scopeState {
	if r.singleThreaded {
		return &r.stScope
	}
	if r.activeScopes.Load() == 0 {
		return nil
	}
	gid := getGID()
	r.scopesMu.RLock()
	gs := r.scopes[gid]
	r.scopesMu.RUnlock()
	if gs == nil {
		return nil
	}
	return &gs.scopeState
}

// ActiveScopeStats returns the atomic active-scope count and backing map size (for leak testing).
func (r *Runtime) ActiveScopeStats() (int32, int) {
	if r.singleThreaded {
		return 0, 0
	}
	r.scopesMu.RLock()
	n := len(r.scopes)
	active := r.activeScopes.Load()
	r.scopesMu.RUnlock()
	return active, n
}

// ScopesIsNil reports whether the per-goroutine scope map has been released to nil.
func (r *Runtime) ScopesIsNil() bool {
	if r.singleThreaded {
		return true
	}
	r.scopesMu.RLock()
	isNil := r.scopes == nil
	r.scopesMu.RUnlock()
	return isNil
}

// HeapLen returns the current number of nodes queued in the priority heap (for white-box testing).
func (r *Runtime) HeapLen() int {
	r.lock()
	n := r.heap.Len()
	r.unlock()
	return n
}

// RootChildrenCount returns the number of top-level Owners currently attached to rootOwner.
func (r *Runtime) RootChildrenCount() int {
	if r.rootOwner == nil {
		return 0
	}
	count := 0
	for range r.rootOwner.Children() {
		count++
	}
	return count
}

// producerAddLiveConsumerLocked attaches link to prod's live consumer list and transitively
// upgrades prod if prod just transitioned from Non-Live to Live (Angular's producerAddLiveConsumer).
// Caller must hold r.lock().
func (r *Runtime) producerAddLiveConsumerLocked(prod *Producer, link *DependencyLink) {
	if link.isInLiveLocked() {
		return
	}
	wasLive := prod.consumer != nil && prod.consumer.isLiveLocked()
	tail := prod.consumersTail
	link.nextSub = nil
	link.prevSub = tail
	if tail != nil {
		tail.nextSub = link
	} else {
		prod.consumersHead = link
		prod.AddFlag(FlagLive)
	}
	prod.consumersTail = link

	if prod.consumer != nil && !wasLive {
		prod.consumer.AddFlag(FlagLive)
		for upLink := prod.consumer.producersHead; upLink != nil; upLink = upLink.nextDep {
			r.producerAddLiveConsumerLocked(upLink.dep, upLink)
			if h := upLink.dep.GetHeight() + 1; h > prod.consumer.GetHeight() {
				prod.consumer.SetHeight(h)
			}
		}
	}
}

// producerRemoveLiveConsumerLinkLocked unlinks link from its producer's live consumer list and
// transitively downgrades the producer if it lost its last live consumer (Angular's producerRemoveLiveConsumerLink).
// Caller must hold r.lock().
func (r *Runtime) producerRemoveLiveConsumerLinkLocked(link *DependencyLink) {
	if !link.isInLiveLocked() {
		return
	}
	prod := link.dep
	nextSub := link.nextSub
	prevSub := link.prevSub
	link.nextSub = nil
	link.prevSub = nil

	if nextSub != nil {
		nextSub.prevSub = prevSub
	} else {
		prod.consumersTail = prevSub
	}
	if prevSub != nil {
		prevSub.nextSub = nextSub
	} else {
		prod.consumersHead = nextSub
		if nextSub == nil && !prod.HasFlag(FlagAlwaysLive) {
			prod.RemoveFlag(FlagLive)
		}
		if prod.consumer != nil && !prod.consumer.isLiveLocked() {
			for upLink := prod.consumer.producersHead; upLink != nil; upLink = upLink.nextDep {
				if upLink.isInLiveLocked() {
					r.producerRemoveLiveConsumerLinkLocked(upLink)
				}
			}
		}
	}
}

// propagateSignalChangeLocked marks reachable live consumers FlagDirty (short-circuiting at
// already-dirty intermediate Computeds) and schedules live Effects into PriorityHeap.
// Caller must hold r.lock().
func (r *Runtime) propagateSignalChangeLocked(source *Producer) {
	if source.consumersHead == nil {
		return
	}

	var queueBuf [16]*Consumer
	queue := queueBuf[:0]

	for link := source.consumersHead; link != nil; link = link.nextSub {
		if !link.sub.HasFlag(FlagDisposed) {
			queue = append(queue, link.sub)
		}
	}

	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		queue[head] = nil

		cur.dirtyGen++
		alreadyDirty := cur.HasFlag(FlagDirty)
		if !alreadyDirty {
			cur.AddFlag(FlagDirty)
		}

		if cur.effect != nil {
			r.heap.Insert(cur.effect)
			continue
		}

		if !alreadyDirty && cur.consumersHead != nil {
			for link := cur.consumersHead; link != nil; link = link.nextSub {
				if !link.sub.HasFlag(FlagDisposed) {
					queue = append(queue, link.sub)
				}
			}
		}
	}
}

// relaxHeightsLocked updates topological heights across the reachable live subgraph from root
// using 2-pass Kahn longest-path relaxation and rebuckets any affected Effects in PriorityHeap.
// Returns true without mutating heights if dep.consumer is reachable from root (a cycle).
// Caller must hold r.lock().
func (r *Runtime) relaxHeightsLocked(dep *Producer, root *Consumer) bool {
	minRootH := dep.GetHeight() + 1
	if minRootH <= root.GetHeight() {
		return false
	}

	if root.consumersHead == nil {
		root.SetHeight(minRootH)
		if root.effect != nil {
			r.heap.Rebucket(root.effect, minRootH)
		}
		return false
	}

	inDeg := map[*Consumer]int{root: 0}
	bfs := []*Consumer{root}

	for head := 0; head < len(bfs); head++ {
		u := bfs[head]
		for link := u.consumersHead; link != nil; link = link.nextSub {
			v := link.sub
			if v.HasFlag(FlagDisposed) {
				continue
			}
			if dep.consumer != nil && v == dep.consumer {
				return true
			}
			prev, seen := inDeg[v]
			inDeg[v] = prev + 1
			if !seen {
				bfs = append(bfs, v)
			}
		}
	}

	root.SetHeight(minRootH)
	if root.effect != nil {
		r.heap.Rebucket(root.effect, minRootH)
	}

	var ready []*Consumer
	if inDeg[root] == 0 {
		ready = append(ready, root)
	}

	for head := 0; head < len(ready); head++ {
		u := ready[head]
		uH := u.GetHeight()

		for link := u.consumersHead; link != nil; link = link.nextSub {
			v := link.sub
			if v.HasFlag(FlagDisposed) {
				continue
			}
			if uH+1 > v.GetHeight() {
				v.SetHeight(uH + 1)
				if v.effect != nil {
					r.heap.Rebucket(v.effect, uH+1)
				}
			}
			inDeg[v]--
			if inDeg[v] == 0 {
				ready = append(ready, v)
			}
		}
	}

	return false
}

// NotifySignalWrite propagates dirty notifications to live consumers and triggers scheduling if
// any live consumers exist.
func (r *Runtime) NotifySignalWrite(source *Producer) {
	r.lock()
	if r.isDisposedLocked() {
		r.unlock()
		return
	}
	hasLive := source.consumersHead != nil
	if hasLive {
		r.propagateSignalChangeLocked(source)
	}
	r.unlock()

	if hasLive {
		r.Schedule(true)
	}
}

func (r *Runtime) Schedule(force bool) {
	if r.isDisposed() {
		return
	}

	st := r.peekScope()
	isBatching := st != nil && st.batchDepth > 0
	if isBatching {
		st.batchDirty = true
	}

	r.lock()
	if r.isDisposedLocked() {
		r.unlock()
		return
	}
	if !force && r.flushing {
		r.unlock()
		return
	}
	r.scheduled = true

	if isBatching {
		r.unlock()
		return
	}

	if r.onSchedule != nil {
		shouldDispatch := !r.flushing && !r.dispatchPending
		if shouldDispatch {
			r.dispatchPending = true
		}
		r.unlock()
		if shouldDispatch {
			r.invokeOnSchedule()
		}
		return
	}

	if r.flushing {
		if r.singleThreaded {
			r.unlock()
			return
		}
		myGID := getGID()
		if r.flushingGID == myGID {
			r.unlock()
			return
		}
		targetEpoch := r.flushEpoch + 1
		for r.flushing && !r.isDisposedLocked() && r.flushEpoch < targetEpoch {
			r.flushCond.Wait()
		}
		needTakeover := !r.flushing && r.scheduled && !r.isDisposedLocked()
		r.unlock()
		if needTakeover {
			r.Flush()
		}
		return
	}

	r.unlock()
	r.Flush()
}

func (r *Runtime) invokeOnSchedule() {
	panicked := true
	defer func() {
		if panicked {
			r.lock()
			r.dispatchPending = false
			r.unlock()
		}
	}()
	r.onSchedule(r.Flush)
	panicked = false
}

func (r *Runtime) Flush() {
	if r.isDisposed() {
		return
	}

	var myGID int64
	if !r.singleThreaded {
		myGID = getGID()
	}

	r.lock()
	if r.isDisposedLocked() {
		r.dispatchPending = false
		r.unlock()
		return
	}
	if r.flushing {
		if r.singleThreaded || r.flushingGID == myGID {
			r.unlock()
			return
		}
		targetEpoch := r.flushEpoch + 1
		for r.flushing && !r.isDisposedLocked() && r.flushEpoch < targetEpoch {
			r.flushCond.Wait()
		}
		r.unlock()
		return
	}
	if !r.scheduled && r.heap.Len() == 0 && !r.effectQueue.HasPending() {
		r.dispatchPending = false
		r.unlock()
		return
	}

	r.flushing = true
	r.flushingGID = myGID
	r.dispatchPending = false
	r.unlock()

	normalExit := false
	var settledBatch []func()

	defer func() {
		if !normalExit {
			r.lock()
			r.flushing = false
			r.flushingGID = 0
			r.flushEpoch++
			if !r.singleThreaded {
				r.flushCond.Broadcast()
			}
			r.unlock()
		}
	}()

	iterations := 0
	for {
		r.lock()
		if r.isDisposedLocked() {
			r.flushing = false
			r.flushingGID = 0
			r.flushEpoch++
			if !r.singleThreaded {
				r.flushCond.Broadcast()
			}
			normalExit = true
			r.unlock()
			return
		}

		if !r.scheduled && r.heap.Len() == 0 && !r.effectQueue.HasPending() {
			settledBatch = r.settledQueue.Take()
			r.flushing = false
			r.flushingGID = 0
			r.flushEpoch++
			if !r.singleThreaded {
				r.flushCond.Broadcast()
			}
			normalExit = true
			r.unlock()
			break
		}

		r.scheduled = false
		r.unlock()

		iterations++
		if iterations > maxFlushIterations {
			panic(errors.New("possible infinite update loop detected"))
		}

		for {
			r.lock()
			if r.isDisposedLocked() {
				r.unlock()
				break
			}
			eff := r.heap.PopMin()
			if eff != nil && !eff.HasFlag(FlagDisposed) && !eff.heapEntry.inQueue {
				eff.heapEntry.inQueue = true
				r.effectQueue.Enqueue(eff.effectType(), eff)
			}
			r.unlock()

			if eff == nil {
				break
			}
		}

		r.runEffectPhase(EffectRender, &r.renderSettledQueue)
		r.runEffectPhase(EffectUser, &r.userSettledQueue)
	}

	if len(settledBatch) > 0 {
		r.runSettledCallbacks(settledBatch)
	}
}

func (r *Runtime) runEffectPhase(typ EffectType, settledQ *SettledQueue) {
	r.lock()
	if r.isDisposedLocked() {
		r.unlock()
		return
	}
	batch := r.effectQueue.Take(typ)
	r.unlock()

	if len(batch) > 0 {
		defer func() {
			r.lock()
			r.effectQueue.Recycle(typ, batch)
			r.unlock()
		}()

		for _, eff := range batch {
			r.lock()
			eff.heapEntry.inQueue = false
			disposed := r.isDisposedLocked() || eff.HasFlag(FlagDisposed)
			r.unlock()
			if disposed {
				continue
			}
			eff.execute()
		}
	}

	r.lock()
	if r.isDisposedLocked() {
		r.unlock()
		return
	}
	settled := settledQ.Take()
	r.unlock()

	if len(settled) > 0 {
		r.runSettledCallbacks(settled)
	}
}

func (r *Runtime) runSettledCallbacks(callbacks []func()) {
	r.tracker.RunSuspended(func() {
		for _, cb := range callbacks {
			if r.isDisposed() {
				return
			}
			cb()
		}
	})
}

func (r *Runtime) Dispose() {
	if r.isDefault {
		return
	}

	r.lock()
	if r.isDisposedLocked() {
		r.unlock()
		return
	}
	if r.singleThreaded {
		r.disposed = 1
	} else {
		atomic.StoreUint32(&r.disposed, 1)
	}
	r.scheduled = false
	r.dispatchPending = false
	r.heap.Clear()
	r.effectQueue.Clear()
	r.settledQueue.Clear()
	r.userSettledQueue.Clear()
	r.renderSettledQueue.Clear()
	r.flushEpoch++
	if !r.singleThreaded {
		r.flushCond.Broadcast()
	}
	root := r.rootOwner
	r.unlock()

	if root != nil {
		root.Dispose()
	}
}

func (r *Runtime) CurrentOwner() *Owner {
	return r.tracker.CurrentOwner()
}

func (r *Runtime) CurrentOwnerForLookup() *Owner {
	return r.tracker.CurrentOwnerForLookup()
}

func (r *Runtime) CurrentComputation() *Consumer {
	return r.tracker.CurrentComputation()
}

func (r *Runtime) OnCleanup(fn func()) {
	if r.isDisposed() {
		return
	}
	owner := r.CurrentOwner()
	if owner != nil {
		owner.OnCleanup(fn)
	}
}

func (r *Runtime) OnSettled(fn func()) {
	r.lock()
	if !r.isDisposedLocked() {
		r.settledQueue.Enqueue(fn)
	}
	r.unlock()
}

func (r *Runtime) OnUserSettled(fn func()) {
	r.lock()
	if !r.isDisposedLocked() {
		r.userSettledQueue.Enqueue(fn)
	}
	r.unlock()
}

func (r *Runtime) OnRenderSettled(fn func()) {
	r.lock()
	if !r.isDisposedLocked() {
		r.renderSettledQueue.Enqueue(fn)
	}
	r.unlock()
}
