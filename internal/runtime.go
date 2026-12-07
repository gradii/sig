package internal

import (
	"errors"
	"sync"
	"sync/atomic"
)

type RuntimeConfig struct {
	SingleThreaded bool
	OnSchedule     func(flush func())
	IsDefault      bool
}

type scopeState struct {
	currentOwner       *Owner
	currentComputation *Computed
	untrackedDepth     int // 0 means tracking enabled
	batchDepth         int
	batchDirty         bool
	computingStack     []*Computed
}

type goroutineScope struct {
	scopeState
	refCount int
}

type Runtime struct {
	mu             sync.Mutex
	flushCond      *sync.Cond
	singleThreaded bool
	isDefault      bool
	onSchedule     func(flush func())

	disposedAtom    atomic.Bool
	disposed        bool
	scheduled       bool
	flushing        bool
	flushingGID     int64
	dispatchPending bool
	flushEpoch      uint64

	rootOwner *Owner
	tracker   *Tracker

	heap               *PriorityHeap
	effectQueue        *EffectQueue
	settledQueue       *SettledQueue
	userSettledQueue   *SettledQueue
	renderSettledQueue *SettledQueue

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
		singleThreaded:     cfg.SingleThreaded,
		isDefault:          cfg.IsDefault,
		onSchedule:         cfg.OnSchedule,
		heap:               NewHeap(),
		effectQueue:        NewEffectQueue(),
		settledQueue:       NewSettledQueue(),
		userSettledQueue:   NewSettledQueue(),
		renderSettledQueue: NewSettledQueue(),
	}
	r.tracker = &Tracker{rt: r}
	if !cfg.SingleThreaded {
		r.flushCond = sync.NewCond(&r.mu)
	}
	if !cfg.IsDefault {
		r.rootOwner = newRootOwner(r)
	}
	return r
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
		return r.disposed
	}
	return r.disposedAtom.Load()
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
		gs = &goroutineScope{}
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
		}
	}
	r.scopesMu.Unlock()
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

func (r *Runtime) removeFromHeap(c *Computed) {
	r.lock()
	r.heap.Remove(c)
	r.unlock()
}

// propagateSignalChangeLocked marks direct subscribers FlagDirty (inserting them into the heap)
// and marks transitive Computed subscribers FlagCheck via iterative BFS.
// Caller must hold r.lock().
func (r *Runtime) propagateSignalChangeLocked(source *Signal) {
	var directBuf [16]*Computed
	direct := directBuf[:0]

	source.rlock()
	for link := source.subsHead; link != nil; link = link.nextSub {
		if !link.sub.HasFlag(FlagDisposed) {
			direct = append(direct, link.sub)
		}
	}
	source.runlock()

	if len(direct) == 0 {
		return
	}

	var queueBuf [16]*Computed
	queue := queueBuf[:0]

	for _, sub := range direct {
		sub.dirtyGen++
		sub.AddFlag(FlagDirty)
		r.heap.Insert(sub)
		if !sub.isEffect {
			queue = append(queue, sub)
		}
	}

	if len(queue) == 0 {
		return
	}

	var visitedBuf [32]*Computed
	visitedSlice := visitedBuf[:0]
	var visitedMap map[*Computed]struct{}

	isVisited := func(n *Computed) bool {
		if visitedMap != nil {
			_, ok := visitedMap[n]
			return ok
		}
		for _, v := range visitedSlice {
			if v == n {
				return true
			}
		}
		return false
	}

	markVisited := func(n *Computed) {
		if visitedMap != nil {
			visitedMap[n] = struct{}{}
			return
		}
		if len(visitedSlice) < cap(visitedSlice) {
			visitedSlice = append(visitedSlice, n)
			return
		}
		visitedMap = make(map[*Computed]struct{}, 64)
		for _, v := range visitedSlice {
			visitedMap[v] = struct{}{}
		}
		visitedMap[n] = struct{}{}
	}

	for _, sub := range queue {
		markVisited(sub)
	}

	var nextSubsBuf [16]*Computed
	for head := 0; head < len(queue); head++ {
		curr := queue[head]

		nextSubs := nextSubsBuf[:0]
		curr.Signal.rlock()
		for link := curr.Signal.subsHead; link != nil; link = link.nextSub {
			ds := link.sub
			if !ds.isEffect && !ds.HasFlag(FlagDisposed) {
				nextSubs = append(nextSubs, ds)
			}
		}
		curr.Signal.runlock()

		for _, ds := range nextSubs {
			if isVisited(ds) {
				continue
			}
			markVisited(ds)
			// By invariant, if ds already has FlagCheck, all of its current downstream
			// nodes also have FlagCheck (any newly added link requires pulling ds clean first).
			if !ds.HasFlag(FlagCheck) {
				ds.AddFlag(FlagCheck)
				queue = append(queue, ds)
			}
		}
	}
}

// relaxHeightsLocked updates topological heights across the reachable subgraph from root
// using 2-pass Kahn longest-path relaxation and rebuckets any affected nodes already in the heap.
// Returns true without mutating heights if dep.computed is reachable from root (a dependency cycle).
// Caller must hold r.lock().
func (r *Runtime) relaxHeightsLocked(dep *Signal, root *Computed) bool {
	minRootH := dep.GetHeight() + 1
	if minRootH <= root.GetHeight() {
		return false
	}

	root.Signal.rlock()
	hasSubs := root.Signal.subsHead != nil
	root.Signal.runlock()
	if !hasSubs {
		root.SetHeight(minRootH)
		r.heap.Rebucket(root, minRootH)
		return false
	}

	// Pass 1: collect reachable subgraph and compute local in-degrees within the subgraph.
	inDeg := map[*Computed]int{root: 0}
	bfs := []*Computed{root}

	for head := 0; head < len(bfs); head++ {
		u := bfs[head]
		u.Signal.rlock()
		for link := u.Signal.subsHead; link != nil; link = link.nextSub {
			v := link.sub
			if v.HasFlag(FlagDisposed) {
				continue
			}
			if dep.computed != nil && v == dep.computed {
				u.Signal.runlock()
				return true
			}
			prev, seen := inDeg[v]
			inDeg[v] = prev + 1
			if !seen {
				bfs = append(bfs, v)
			}
		}
		u.Signal.runlock()
	}

	root.SetHeight(minRootH)
	r.heap.Rebucket(root, minRootH)

	// Pass 2: Kahn topological longest-path relaxation.
	var ready []*Computed
	if inDeg[root] == 0 {
		ready = append(ready, root)
	}

	for head := 0; head < len(ready); head++ {
		u := ready[head]
		uH := u.GetHeight()

		u.Signal.rlock()
		for link := u.Signal.subsHead; link != nil; link = link.nextSub {
			v := link.sub
			if v.HasFlag(FlagDisposed) {
				continue
			}
			if uH+1 > v.GetHeight() {
				v.SetHeight(uH + 1)
				r.heap.Rebucket(v, uH+1)
			}
			inDeg[v]--
			if inDeg[v] == 0 {
				ready = append(ready, v)
			}
		}
		u.Signal.runlock()
	}

	return false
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
	if r.disposed {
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
		for r.flushing && !r.disposed && r.flushEpoch < targetEpoch {
			r.flushCond.Wait()
		}
		needTakeover := !r.flushing && r.scheduled && !r.disposed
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
	if r.disposed {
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
		for r.flushing && !r.disposed && r.flushEpoch < targetEpoch {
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
		if r.disposed {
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
			if r.disposed {
				r.unlock()
				break
			}
			node := r.heap.PopMin()
			r.unlock()

			if node == nil {
				break
			}
			r.recomputeFromFlush(node)
		}

		r.runEffectPhase(EffectRender, r.renderSettledQueue)
		r.runEffectPhase(EffectUser, r.userSettledQueue)
	}

	if len(settledBatch) > 0 {
		r.runSettledCallbacks(settledBatch)
	}
}

func (r *Runtime) runEffectPhase(typ EffectType, settledQ *SettledQueue) {
	r.lock()
	if r.disposed {
		r.unlock()
		return
	}
	effects := r.effectQueue.Take(typ)
	r.unlock()

	for _, effect := range effects {
		if r.isDisposed() {
			return
		}
		effect()
	}

	r.lock()
	if r.disposed {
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

func (r *Runtime) recomputeFromFlush(node *Computed) {
	if r.isDisposed() || node.HasFlag(FlagDisposed) {
		return
	}
	if node.isEffect {
		node.scheduleEffectExecution()
		return
	}
	node.Owner.run.lock(r.singleThreaded)
	defer node.Owner.run.unlock(r.singleThreaded)
	node.recomputeLockedOwner(false)
}

func (r *Runtime) Dispose() {
	if r.isDefault {
		return
	}

	r.lock()
	if r.disposed {
		r.unlock()
		return
	}
	r.disposed = true
	r.disposedAtom.Store(true)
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

func (r *Runtime) CurrentComputation() *Computed {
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
	if !r.disposed {
		r.settledQueue.Enqueue(fn)
	}
	r.unlock()
}

func (r *Runtime) OnUserSettled(fn func()) {
	r.lock()
	if !r.disposed {
		r.userSettledQueue.Enqueue(fn)
	}
	r.unlock()
}

func (r *Runtime) OnRenderSettled(fn func()) {
	r.lock()
	if !r.disposed {
		r.renderSettledQueue.Enqueue(fn)
	}
	r.unlock()
}
