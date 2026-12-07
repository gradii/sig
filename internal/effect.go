package internal

type EffectNode struct {
	Consumer
	fn func()
}

func (r *Runtime) NewEffect(typ EffectType, effect func()) *EffectNode {
	e := &EffectNode{
		fn: effect,
	}
	e.initConsumer(r, "", true /*allowSignalWrites*/, true /*alwaysLive*/, true /*isEffect*/, typ)
	e.runEffectFn = e.execute

	if !r.isDisposed() {
		// Wrap initial synchronous run in NewBatch so any self-writes inside effect()
		// settle cleanly after the first run finishes tracking all of its dependencies.
		r.NewBatch(e.execute)
	}

	return e
}

func (e *EffectNode) Type() EffectType {
	return e.effectType
}

func (e *EffectNode) execute() {
	r := e.rt
	e.run.lock(r.singleThreaded)
	defer e.run.unlock(r.singleThreaded)

	if r.isDisposed() || e.HasFlag(FlagDisposed) {
		return
	}

	wasInitialized := e.initialized
	e.RemoveFlag(FlagDirty)
	if wasInitialized && !e.pollProducersForChangeLockedOwner() {
		return
	}
	e.initialized = true

	r.tracker.RunWithConsumer(&e.Consumer, true, func() {
		if wasInitialized && e.owner != nil {
			r.tracker.RunUntracked(func() {
				var firstUnhandled any
				e.owner.cleanupWith(&firstUnhandled)
				if firstUnhandled != nil {
					panic(firstUnhandled)
				}
			})
		}

		e.resetBeforeComputation()
		defer e.finalizeAfterComputation()
		e.fn()
	})
}
