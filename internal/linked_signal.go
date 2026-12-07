package internal

import "fmt"

type LinkedComputeFn[S, D any] func(src S, prevSrc S, prevVal D, hasPrev bool) D

// LinkedSignalNode is a writable derived node whose state resets when upstream dependencies change
// while allowing explicit manual overrides in between (aligned with Angular's linked_signal.ts).
type LinkedSignalNode[S, D any] struct {
	Consumer

	sourceValue S
	value       D
	err         any
	state       valueState

	source    func() S
	compute   LinkedComputeFn[S, D]
	equal     func(a, b D) bool
	customSet func(val D, rawSet func(D))
}

func NewLinkedSignalNode[S, D any](
	r *Runtime,
	source func() S,
	compute LinkedComputeFn[S, D],
	equal func(a, b D) bool,
	debugName string,
	customSet func(val D, rawSet func(D)),
) *LinkedSignalNode[S, D] {
	if equal == nil {
		equal = DefaultEqual[D]()
	}
	l := &LinkedSignalNode[S, D]{
		state:     stateUnset,
		source:    source,
		compute:   compute,
		equal:     equal,
		customSet: customSet,
	}
	l.initConsumer(r, debugName, false /*allowSignalWrites*/, false /*alwaysLive*/, false /*isEffect*/, 0)
	l.mustRecomputeFn = l.mustRecompute
	l.recomputeValueFn = l.recomputeValue
	return l
}

func (l *LinkedSignalNode[S, D]) mustRecompute() bool {
	l.valRLock()
	st := l.state
	l.valRUnlock()
	return st == stateUnset || st == stateComputing
}

func (l *LinkedSignalNode[S, D]) Read() D {
	l.updateValueVersion()
	l.producerAccessed()

	l.valRLock()
	st := l.state
	val := l.value
	err := l.err
	l.valRUnlock()

	if st == stateErrored {
		panic(err)
	}
	return val
}

func (l *LinkedSignalNode[S, D]) Write(newValue D) {
	r := l.rt
	r.AssertWritesAllowed()
	if r.isDisposed() {
		return
	}

	if l.customSet != nil {
		l.customSet(newValue, l.RawWrite)
		return
	}
	l.RawWrite(newValue)
}

func (l *LinkedSignalNode[S, D]) RawWrite(newValue D) {
	r := l.rt
	r.AssertWritesAllowed()
	if r.isDisposed() {
		return
	}

	// Capture initial dependencies or acknowledge pending upstream changes before overriding.
	r.tracker.RunUntracked(l.updateValueVersion)

	changed := false
	for {
		l.valRLock()
		oldState := l.state
		oldVal := l.value
		oldVer := l.version
		eq := l.equal
		l.valRUnlock()

		if oldState == stateValue {
			var isEqual bool
			r.tracker.RunSuspended(func() {
				isEqual = eq(oldVal, newValue)
			})
			if isEqual {
				l.markCleanAfterManualWrite()
				return
			}
		}

		l.valLock()
		if l.version == oldVer && l.state == oldState {
			l.value = newValue
			l.err = nil
			l.state = stateValue
			l.version++
			r.IncrementEpoch()
			changed = true
			l.valUnlock()
			break
		}
		l.valUnlock()
	}

	l.markCleanAfterManualWrite()
	if changed {
		r.NotifySignalWrite(&l.Producer)
	}
}

func (l *LinkedSignalNode[S, D]) markCleanAfterManualWrite() {
	r := l.rt
	r.lock()
	l.RemoveFlag(FlagDirty)
	l.setLastCleanEpoch(r.Epoch())
	r.unlock()
}

func (l *LinkedSignalNode[S, D]) Update(updater func(D) D) {
	r := l.rt
	r.AssertWritesAllowed()
	if r.isDisposed() {
		return
	}

	r.tracker.RunUntracked(l.updateValueVersion)

	l.valRLock()
	st := l.state
	curr := l.value
	err := l.err
	l.valRUnlock()

	if st == stateErrored {
		panic(err)
	}

	var next D
	r.tracker.RunUntracked(func() {
		next = updater(curr)
	})

	if l.customSet != nil {
		l.customSet(next, l.RawWrite)
		return
	}
	l.RawWrite(next)
}

func (l *LinkedSignalNode[S, D]) FormatString() string {
	var val D
	l.rt.tracker.RunUntracked(func() {
		val = l.Read()
	})
	if l.debugName != "" {
		return fmt.Sprintf("[LinkedSignal (%s): %v]", l.debugName, val)
	}
	return fmt.Sprintf("[LinkedSignal: %v]", val)
}

func (l *LinkedSignalNode[S, D]) recomputeValue() {
	r := l.rt

	l.valLock()
	if l.state == stateComputing {
		l.valUnlock()
		panic("sig: Detected cycle in computations.")
	}
	oldVal := l.value
	oldSrc := l.sourceValue
	oldState := l.state
	eq := l.equal
	l.state = stateComputing
	l.valUnlock()

	oldValid := oldState == stateValue
	var newSrc S
	var newVal D
	wasEqual := false
	panicked := false
	var caughtErr any

	r.tracker.RunWithConsumer(&l.Consumer, false, func() {
		if l.owner != nil {
			r.tracker.RunUntracked(func() {
				var firstUnhandled any
				l.owner.cleanupWith(&firstUnhandled)
				if firstUnhandled != nil {
					panic(firstUnhandled)
				}
			})
		}

		l.resetBeforeComputation()
		defer l.finalizeAfterComputation()

		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
				caughtErr = rec
			}
		}()

		newSrc = l.source()
		newVal = l.compute(newSrc, oldSrc, oldVal, oldValid)
		if oldValid {
			r.tracker.RunSuspended(func() {
				wasEqual = eq(oldVal, newVal)
			})
		}
	})

	if panicked {
		l.valLock()
		var zeroD D
		l.value = zeroD
		l.err = caughtErr
		l.state = stateErrored
		if oldValid {
			l.version++
		}
		l.valUnlock()
		return
	}

	if oldValid && wasEqual {
		l.valLock()
		l.sourceValue = newSrc
		l.value = oldVal
		l.err = nil
		l.state = stateValue
		l.valUnlock()
		return
	}

	l.valLock()
	l.sourceValue = newSrc
	l.value = newVal
	l.err = nil
	l.state = stateValue
	l.version++
	l.valUnlock()
}
