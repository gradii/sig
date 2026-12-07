package internal

import (
	"fmt"
	"reflect"
)

// ComputedNode is a strictly read-only, lazily evaluated memoized derivation node.
type ComputedNode[T any] struct {
	Consumer

	err     any
	value   T
	equal   func(a, b T) bool
	compute func() T
}

func (c *ComputedNode[T]) Init(r *Runtime, compute func() T, equal func(a, b T) bool, debugName string) {
	flags := FlagUnset
	if equal == nil && IsStrictlyComparable(reflect.TypeFor[T]()) {
		flags |= FlagComparable
	}
	c.state = stateUnset
	c.equal = equal
	c.compute = compute
	c.initConsumer(r, debugName, flags, nil, c)
}

func (c *ComputedNode[T]) Read() T {
	c.updateValueVersion()
	c.producerAccessed()

	c.valRLock()
	st := c.state
	val := c.value
	err := c.err
	c.valRUnlock()

	if st == stateErrored {
		panic(err)
	}
	return val
}

func (c *ComputedNode[T]) FormatString() string {
	gid, st := c.rt.tracker.enterUntracked()
	val := c.Read()
	c.rt.tracker.leaveUntracked(gid, st)

	if c.debugName != "" {
		return fmt.Sprintf("[Computed (%s): %v]", c.debugName, val)
	}
	return fmt.Sprintf("[Computed: %v]", val)
}

func (c *ComputedNode[T]) recomputeValue() {
	r := c.rt

	c.valLock()
	if c.state == stateComputing {
		c.valUnlock()
		panic("sig: Detected cycle in computations.")
	}
	oldVal := c.value
	oldState := c.state
	eq := c.equal
	c.state = stateComputing
	c.AddFlag(FlagUnset)
	c.valUnlock()

	var newVal T
	wasEqual := false
	panicked := false
	var caughtErr any

	r.tracker.RunWithConsumer(&c.Consumer, false, func() {
		c.runOwnerCleanups()

		c.resetBeforeComputation()
		defer c.finalizeAfterComputation()

		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
				caughtErr = rec
			}
		}()

		newVal = c.compute()
		if oldState == stateValue {
			wasEqual = evalNodeEqual(&c.Producer, eq, oldVal, newVal)
		}
	})

	if panicked {
		c.valLock()
		var zero T
		c.value = zero
		c.err = caughtErr
		c.state = stateErrored
		c.RemoveFlag(FlagUnset)
		if oldState == stateValue {
			c.version++
		}
		c.valUnlock()
		return
	}

	if oldState == stateValue && wasEqual {
		c.valLock()
		c.value = oldVal
		c.err = nil
		c.state = stateValue
		c.RemoveFlag(FlagUnset)
		c.valUnlock()
		return
	}

	c.valLock()
	c.value = newVal
	c.err = nil
	c.state = stateValue
	c.RemoveFlag(FlagUnset)
	c.version++
	c.valUnlock()
}
