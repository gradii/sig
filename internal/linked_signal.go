package internal

import (
	"fmt"
	"reflect"
)

type LinkedComputeFn[S, D any] func(src S, prevSrc S, prevVal D, hasPrev bool) D

// LinkedSignalNode is a writable derived node whose state resets when upstream dependencies change
// while allowing explicit manual overrides in between (aligned with Angular's linked_signal.ts).
type LinkedSignalNode[S, D any] struct {
	Consumer

	err         any
	sourceValue S
	value       D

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
	flags := FlagUnset
	if equal == nil && IsStrictlyComparable(reflect.TypeFor[D]()) {
		flags |= FlagComparable
	}
	l := &LinkedSignalNode[S, D]{
		source:    source,
		compute:   compute,
		equal:     equal,
		customSet: customSet,
	}
	l.state = stateUnset
	l.initConsumer(r, debugName, flags, nil, l)
	return l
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
	gid, st := r.tracker.enterUntracked()
	l.updateValueVersion()
	r.tracker.leaveUntracked(gid, st)

	l.run.lock(r.singleThreaded)
	if r.isDisposed() || l.HasFlag(FlagDisposed) {
		l.run.unlock(r.singleThreaded)
		return
	}

	r.lock()
	startGen := l.dirtyGen
	cleanEpoch := r.Epoch()
	r.unlock()

	changed := false
	targetEpoch := cleanEpoch
	for {
		l.valRLock()
		oldState := l.state
		oldVal := l.value
		oldVer := l.version
		eq := l.equal
		l.valRUnlock()

		if oldState == stateValue {
			if evalNodeEqual(&l.Producer, eq, oldVal, newValue) {
				l.markCleanAfterManualWrite(startGen, cleanEpoch, cleanEpoch)
				l.run.unlock(r.singleThreaded)
				return
			}
		}

		l.valLock()
		if l.version == oldVer && l.state == oldState {
			l.value = newValue
			l.err = nil
			l.state = stateValue
			l.RemoveFlag(FlagUnset)
			l.version++
			targetEpoch = r.IncrementEpoch()
			changed = true
			l.valUnlock()
			break
		}
		l.valUnlock()
	}

	l.markCleanAfterManualWrite(startGen, cleanEpoch, targetEpoch)
	l.run.unlock(r.singleThreaded)

	if changed {
		r.NotifySignalWrite(&l.Producer)
	}
}

func (l *LinkedSignalNode[S, D]) markCleanAfterManualWrite(startGen, cleanEpoch, targetEpoch uint64) {
	r := l.rt
	r.lock()
	if l.dirtyGen == startGen {
		l.RemoveFlag(FlagDirty)
		if targetEpoch == cleanEpoch || targetEpoch == cleanEpoch+1 {
			l.setLastCleanEpoch(targetEpoch)
		}
	}
	r.unlock()
}

func (l *LinkedSignalNode[S, D]) Update(updater func(D) D) {
	r := l.rt
	r.AssertWritesAllowed()
	if r.isDisposed() {
		return
	}

	gid, sc := r.tracker.enterUntracked()
	l.updateValueVersion()
	r.tracker.leaveUntracked(gid, sc)

	l.valRLock()
	st := l.state
	curr := l.value
	err := l.err
	l.valRUnlock()

	if st == stateErrored {
		panic(err)
	}

	gid2, sc2 := r.tracker.enterUntracked()
	next := updater(curr)
	r.tracker.leaveUntracked(gid2, sc2)

	if l.customSet != nil {
		l.customSet(next, l.RawWrite)
		return
	}
	l.RawWrite(next)
}

func (l *LinkedSignalNode[S, D]) FormatString() string {
	gid, st := l.rt.tracker.enterUntracked()
	val := l.Read()
	l.rt.tracker.leaveUntracked(gid, st)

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
	l.AddFlag(FlagUnset)
	l.valUnlock()

	oldValid := oldState == stateValue
	var newSrc S
	var newVal D
	wasEqual := false
	panicked := false
	var caughtErr any

	r.tracker.RunWithConsumer(&l.Consumer, false, func() {
		l.runOwnerCleanups()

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
			wasEqual = evalNodeEqual(&l.Producer, eq, oldVal, newVal)
		}
	})

	if panicked {
		l.valLock()
		var zeroD D
		l.value = zeroD
		l.err = caughtErr
		l.state = stateErrored
		l.RemoveFlag(FlagUnset)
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
		l.RemoveFlag(FlagUnset)
		l.valUnlock()
		return
	}

	l.valLock()
	l.sourceValue = newSrc
	l.value = newVal
	l.err = nil
	l.state = stateValue
	l.RemoveFlag(FlagUnset)
	l.version++
	l.valUnlock()
}
