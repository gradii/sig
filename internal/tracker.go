package internal

type Tracker struct {
	rt *Runtime
}

func (t *Tracker) IsTracking() bool {
	st := t.rt.peekScope()
	if st == nil {
		return true
	}
	return st.untrackedDepth == 0
}

func (t *Tracker) CurrentOwner() *Owner {
	st := t.rt.peekScope()
	if st == nil {
		return nil
	}
	return st.currentOwner
}

func (t *Tracker) CurrentComputation() *Computed {
	st := t.rt.peekScope()
	if st == nil {
		return nil
	}
	return st.currentComputation
}

func (t *Tracker) IsComputing(node *Computed) bool {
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

	prev := st.currentOwner
	st.currentOwner = owner
	defer func() {
		st.currentOwner = prev
	}()

	fn()
}

func (t *Tracker) RunWithComputation(node *Computed, fn func()) {
	gid, st := t.rt.enterScope()
	defer t.rt.leaveScope(gid)
	defer node.recover()

	for _, active := range st.computingStack {
		if active == node {
			panic("sig: cyclic dependency detected")
		}
	}

	prevOwner := st.currentOwner
	prevComp := st.currentComputation
	prevUntracked := st.untrackedDepth

	st.currentOwner = node.Owner
	st.currentComputation = node
	// Always enable tracking for a computation's body even if triggered inside an outer Untrack.
	st.untrackedDepth = 0
	st.computingStack = append(st.computingStack, node)

	defer func() {
		last := len(st.computingStack) - 1
		st.computingStack[last] = nil
		st.computingStack = st.computingStack[:last]
		st.currentOwner = prevOwner
		st.currentComputation = prevComp
		st.untrackedDepth = prevUntracked
	}()

	fn()
}

func (t *Tracker) RunUntracked(fn func()) {
	gid, st := t.rt.enterScope()
	defer t.rt.leaveScope(gid)

	st.untrackedDepth++
	defer func() {
		st.untrackedDepth--
	}()

	fn()
}

// RunSuspended temporarily clears currentOwner and currentComputation so callbacks
// such as OnSettled do not accidentally attach reads or cleanups to an enclosing computation.
func (t *Tracker) RunSuspended(fn func()) {
	st := t.rt.peekScope()
	if st == nil || (st.currentOwner == nil && st.currentComputation == nil) {
		fn()
		return
	}

	prevOwner := st.currentOwner
	prevComp := st.currentComputation
	st.currentOwner = nil
	st.currentComputation = nil
	defer func() {
		st.currentOwner = prevOwner
		st.currentComputation = prevComp
	}()

	fn()
}

func (t *Tracker) Track(node *Signal) {
	st := t.rt.peekScope()
	if st == nil || st.currentComputation == nil || st.untrackedDepth > 0 {
		return
	}
	comp := st.currentComputation
	comp.Link(comp, node)
}
