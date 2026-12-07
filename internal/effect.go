package internal

type EffectNode struct {
	Consumer
	heapEntry heapNode
	fn        func()
}

func (r *Runtime) NewEffect(typ EffectType, effect func()) *EffectNode {
	e := &EffectNode{
		fn: effect,
	}
	flags := FlagAllowWrites | FlagAlwaysLive | FlagLive | FlagIsEffect
	if typ == EffectUser {
		flags |= FlagEffectUser
	}
	e.initConsumer(r, "", flags, e, nil)

	if !r.isDisposed() {
		// Wrap initial synchronous run in NewBatch so any self-writes inside effect()
		// settle cleanly after the first run finishes tracking all of its dependencies.
		r.NewBatch(e.execute)
	}

	return e
}

func (e *EffectNode) effectType() EffectType {
	if e.HasFlag(FlagEffectUser) {
		return EffectUser
	}
	return EffectRender
}

func (e *EffectNode) execute() {
	r := e.rt
	e.run.lock(r.singleThreaded)
	defer e.run.unlock(r.singleThreaded)

	if r.isDisposed() || e.HasFlag(FlagDisposed) {
		return
	}

	wasInitialized := e.heapEntry.initialized
	e.RemoveFlag(FlagDirty)
	if wasInitialized && !e.pollProducersForChangeLockedOwner() {
		return
	}
	e.heapEntry.initialized = true

	r.tracker.RunWithConsumer(&e.Consumer, true, func() {
		if wasInitialized {
			e.runOwnerCleanups()
		}

		e.resetBeforeComputation()
		defer e.finalizeAfterComputation()
		e.fn()
	})
}
