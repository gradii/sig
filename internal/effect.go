package internal

type EffectType int

const (
	EffectRender EffectType = iota
	EffectUser
)

type Effect struct {
	*Computed
}

func (r *Runtime) NewEffect(typ EffectType, effect func()) *Effect {
	sig := r.NewSignal(nil, ComparablePredicate)
	c := &Computed{
		Owner:      r.newOwner(true),
		Signal:     sig,
		isEffect:   true,
		effectType: typ,
		compute: func(node *Computed) any {
			effect()
			return nil
		},
	}
	sig.computed = c

	c.OnDispose(func() {
		c.AddFlag(FlagDisposed)
		r.removeFromHeap(c)
		c.ClearDeps()
	})

	e := &Effect{Computed: c}

	if !r.isDisposed() {
		c.Owner.run.lock(r.singleThreaded)
		c.runEffectLockedOwner()
		c.Owner.run.unlock(r.singleThreaded)
	}

	return e
}

func (e *Effect) Type() EffectType {
	return e.effectType
}

func (c *Computed) scheduleEffectExecution() {
	r := c.Owner.rt
	c.Owner.run.lock(r.singleThreaded)
	defer c.Owner.run.unlock(r.singleThreaded)

	if r.isDisposed() || c.HasFlag(FlagDisposed) {
		return
	}

	c.RemoveFlag(FlagDirty | FlagCheck)
	c.DisposeChildren()
	c.ClearDeps()

	r.lock()
	if !r.disposed && !c.HasFlag(FlagDisposed) && !c.inEffectQueue {
		c.inEffectQueue = true
		r.effectQueue.Enqueue(c.effectType, func() {
			r.lock()
			c.inEffectQueue = false
			disposed := r.disposed || c.HasFlag(FlagDisposed)
			r.unlock()
			if disposed {
				return
			}

			c.Owner.run.lock(r.singleThreaded)
			defer c.Owner.run.unlock(r.singleThreaded)
			c.runEffectLockedOwner()
		})
	}
	r.unlock()
}

func (c *Computed) runEffectLockedOwner() {
	r := c.Owner.rt
	if r.isDisposed() || c.HasFlag(FlagDisposed) {
		return
	}

	c.lock()
	shouldCleanup := c.initialized
	c.initialized = true
	c.unlock()

	r.tracker.RunWithComputation(c, func() {
		if shouldCleanup {
			r.tracker.RunUntracked(func() {
				var firstUnhandled any
				c.cleanupWith(&firstUnhandled)
				c.ClearDeps()
				if firstUnhandled != nil {
					panic(firstUnhandled)
				}
			})
		}
		c.compute(c)
	})
}
