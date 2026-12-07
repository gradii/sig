package internal

type Tracker struct {
	rt *Runtime
}

// UpdatesAllowed reports whether signal writes are allowed in the current execution context
// (Angular's producerUpdatesAllowed in graph.ts).
func (t *Tracker) UpdatesAllowed() bool {
	st := t.rt.peekScope()
	if st == nil || st.currentConsumer == nil {
		return true
	}
	return st.currentConsumer.HasFlag(FlagAllowWrites)
}

// CurrentOwnerForLookup returns the closest enclosing Owner without forcing lazy Owner allocation
// on a pure Computed/LinkedSignal (used for read-only Context.Value and lexicalParent capture).
func (t *Tracker) CurrentOwnerForLookup() *Owner {
	st := t.rt.peekScope()
	if st == nil {
		return nil
	}
	return st.currentOwner
}

// CurrentOwner returns the active Owner, lazily materializing one if currently inside a pure
// Computed/LinkedSignal that registers cleanups, contexts, or child Owners/Effects.
func (t *Tracker) CurrentOwner() *Owner {
	st := t.rt.peekScope()
	if st == nil {
		return nil
	}
	if st.lazyOwnerConsumer != nil {
		o := st.lazyOwnerConsumer.ensureOwner()
		st.currentOwner = o
		st.lazyOwnerConsumer = nil
		return o
	}
	return st.currentOwner
}

func (t *Tracker) CurrentComputation() *Consumer {
	st := t.rt.peekScope()
	if st == nil {
		return nil
	}
	return st.currentConsumer
}

func (t *Tracker) IsComputing(node *Consumer) bool {
	if node == nil {
		return false
	}
	st := t.rt.peekScope()
	if st == nil {
		return false
	}
	for _, active := range st.computingStack {
		if active == node {
			return true
		}
	}
	return false
}

func (t *Tracker) RunWithOwner(owner *Owner, fn func()) {
	gid, st := t.rt.enterScope()
	defer t.rt.leaveScope(gid)
	defer owner.recover()

	prevOwner := st.currentOwner
	prevLazy := st.lazyOwnerConsumer
	st.currentOwner = owner
	st.lazyOwnerConsumer = nil
	defer func() {
		st.currentOwner = prevOwner
		st.lazyOwnerConsumer = prevLazy
	}()

	fn()
}

// RunWithConsumer executes fn inside node's reactive tracking scope.
// For pure derivations (Computed/LinkedSignal), panics propagate directly to the caller's
// error-caching state machine; for Effects, panics route through Owner.OnError recovery.
func (t *Tracker) RunWithConsumer(node *Consumer, recoverViaOwner bool, fn func()) {
	gid, st := t.rt.enterScope()
	defer t.rt.leaveScope(gid)
	if recoverViaOwner {
		defer func() {
			if r := recover(); r != nil {
				owner := node.owner
				if owner == nil {
					owner = node.lexicalParent
				}
				if owner == nil || !owner.tryHandlePanic(r) {
					panic(r)
				}
			}
		}()
	}

	for _, active := range st.computingStack {
		if active == node {
			panic("sig: Detected cycle in computations.")
		}
	}

	prevOwner := st.currentOwner
	prevLazy := st.lazyOwnerConsumer
	prevConsumer := st.currentConsumer
	prevUntracked := st.untrackedDepth

	if node.owner != nil {
		st.currentOwner = node.owner
		st.lazyOwnerConsumer = nil
	} else {
		st.currentOwner = node.lexicalParent
		st.lazyOwnerConsumer = node
	}
	st.currentConsumer = node
	st.untrackedDepth = 0
	st.computingStack = append(st.computingStack, node)

	defer func() {
		last := len(st.computingStack) - 1
		st.computingStack[last] = nil
		st.computingStack = st.computingStack[:last]
		st.currentOwner = prevOwner
		st.lazyOwnerConsumer = prevLazy
		st.currentConsumer = prevConsumer
		st.untrackedDepth = prevUntracked
	}()

	fn()
}

func (t *Tracker) enterUntracked() (int64, *scopeState) {
	gid, st := t.rt.enterScope()
	st.untrackedDepth++
	return gid, st
}

func (t *Tracker) leaveUntracked(gid int64, st *scopeState) {
	st.untrackedDepth--
	t.rt.leaveScope(gid)
}

func (t *Tracker) RunUntracked(fn func()) {
	gid, st := t.enterUntracked()
	defer t.leaveUntracked(gid, st)
	fn()
}

// RunSuspended temporarily suspends both dependency tracking and active consumer context
// (used when evaluating equality predicates and settled callbacks so reads never leak).
func (t *Tracker) RunSuspended(fn func()) {
	st := t.rt.peekScope()
	if st == nil || (st.currentOwner == nil && st.lazyOwnerConsumer == nil && st.currentConsumer == nil) {
		fn()
		return
	}

	prevOwner := st.currentOwner
	prevLazy := st.lazyOwnerConsumer
	prevConsumer := st.currentConsumer
	prevUntracked := st.untrackedDepth

	st.currentOwner = nil
	st.lazyOwnerConsumer = nil
	st.currentConsumer = nil
	st.untrackedDepth++
	defer func() {
		st.currentOwner = prevOwner
		st.lazyOwnerConsumer = prevLazy
		st.currentConsumer = prevConsumer
		st.untrackedDepth = prevUntracked
	}()

	fn()
}

// evalEqualSuspended evaluates eq(a, b) with active consumer and dependency tracking suspended,
// avoiding closure creation on the Signal.Write / Computed / LinkedSignal hot paths.
func evalEqualSuspended[T any](t *Tracker, eq func(a, b T) bool, a, b T) bool {
	st := t.rt.peekScope()
	if st == nil || (st.currentOwner == nil && st.lazyOwnerConsumer == nil && st.currentConsumer == nil) {
		return eq(a, b)
	}

	prevOwner := st.currentOwner
	prevLazy := st.lazyOwnerConsumer
	prevConsumer := st.currentConsumer
	prevUntracked := st.untrackedDepth

	st.currentOwner = nil
	st.lazyOwnerConsumer = nil
	st.currentConsumer = nil
	st.untrackedDepth++
	defer func() {
		st.currentOwner = prevOwner
		st.lazyOwnerConsumer = prevLazy
		st.currentConsumer = prevConsumer
		st.untrackedDepth = prevUntracked
	}()

	return eq(a, b)
}
