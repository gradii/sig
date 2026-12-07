package internal

import "fmt"

type valueState uint8

const (
	stateUnset valueState = iota
	stateComputing
	stateValue
	stateErrored
)

// ComputedNode is a strictly read-only, lazily evaluated memoized derivation node.
type ComputedNode[T any] struct {
	Consumer

	value   T
	err     any
	state   valueState
	equal   func(a, b T) bool
	compute func() T
}

func NewComputedNode[T any](r *Runtime, compute func() T, equal func(a, b T) bool, debugName string) *ComputedNode[T] {
	if equal == nil {
		equal = DefaultEqual[T]()
	}
	c := &ComputedNode[T]{
		state:   stateUnset,
		equal:   equal,
		compute: compute,
	}
	c.initConsumer(r, debugName, false /*allowSignalWrites*/, false /*alwaysLive*/, false /*isEffect*/, 0)
	c.mustRecomputeFn = c.mustRecompute
	c.recomputeValueFn = c.recomputeValue
	return c
}

func (c *ComputedNode[T]) mustRecompute() bool {
	c.valRLock()
	st := c.state
	c.valRUnlock()
	return st == stateUnset || st == stateComputing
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
	var val T
	c.rt.tracker.RunUntracked(func() {
		val = c.Read()
	})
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
	c.valUnlock()

	var newVal T
	wasEqual := false
	panicked := false
	var caughtErr any

	r.tracker.RunWithConsumer(&c.Consumer, false, func() {
		if c.owner != nil {
			r.tracker.RunUntracked(func() {
				var firstUnhandled any
				c.owner.cleanupWith(&firstUnhandled)
				if firstUnhandled != nil {
					panic(firstUnhandled)
				}
			})
		}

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
			r.tracker.RunSuspended(func() {
				wasEqual = eq(oldVal, newVal)
			})
		}
	})

	if panicked {
		c.valLock()
		var zero T
		c.value = zero
		c.err = caughtErr
		c.state = stateErrored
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
		c.valUnlock()
		return
	}

	c.valLock()
	c.value = newVal
	c.err = nil
	c.state = stateValue
	c.version++
	c.valUnlock()
}
