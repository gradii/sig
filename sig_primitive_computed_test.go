package sig

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/computed_spec.ts
func TestPrimitive_Computed(t *testing.T) {
	t.Run("should create computed and cache until dependency changes", func(t *testing.T) {
		counter := NewSignal(0)

		computedRunCount := 0
		double := NewComputed(func() string {
			computedRunCount++
			return fmt.Sprintf("%d:%d", counter.Read()*2, computedRunCount)
		})

		assert.Equal(t, "0:1", double.Read())

		counter.Write(1)
		assert.Equal(t, "2:2", double.Read())
		assert.Equal(t, "2:2", double.Read())

		counter.Write(2)
		assert.Equal(t, "4:3", double.Read())
		assert.Equal(t, "4:3", double.Read())
	})

	t.Run("should not re-compute if there are no dependencies", func(t *testing.T) {
		tick := 0
		c := NewComputed(func() int {
			tick++
			return tick
		})

		assert.Equal(t, 1, c.Read())
		assert.Equal(t, 1, c.Read())
	})

	t.Run("should not re-compute if dependency is primitive and value did not change", func(t *testing.T) {
		counter := NewSignal(0)

		computedRunCount := 0
		double := NewComputed(func() string {
			computedRunCount++
			return fmt.Sprintf("%d:%d", counter.Read()*2, computedRunCount)
		})

		assert.Equal(t, "0:1", double.Read())

		counter.Write(0)
		assert.Equal(t, "0:1", double.Read())
	})

	t.Run("should chain computed", func(t *testing.T) {
		name := NewSignal("abc")
		reverse := NewComputed(func() string {
			runes := []rune(name.Read())
			for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
				runes[i], runes[j] = runes[j], runes[i]
			}
			return string(runes)
		})
		upper := NewComputed(func() string {
			return strings.ToUpper(reverse.Read())
		})

		assert.Equal(t, "CBA", upper.Read())

		name.Write("foo")
		assert.Equal(t, "OOF", upper.Read())
	})

	t.Run("should evaluate computed only when subscribing and prune inactive conditional branches", func(t *testing.T) {
		name := NewSignal("John")
		age := NewSignal(25)
		show := NewSignal(true)

		computeCount := 0
		displayName := NewComputed(func() string {
			computeCount++
			if show.Read() {
				return fmt.Sprintf("%s aged %d:%d", name.Read(), age.Read(), computeCount)
			}
			return fmt.Sprintf("anonymous:%d", computeCount)
		})

		// Lazy: not evaluated before first Read()
		assert.Equal(t, 0, computeCount)
		assert.Equal(t, "John aged 25:1", displayName.Read())

		show.Write(false)
		assert.Equal(t, "anonymous:2", displayName.Read())

		// Updating detached branch dependency must not cause recomputation
		name.Write("Bob")
		assert.Equal(t, "anonymous:2", displayName.Read())
	})

	t.Run("should detect simple dependency cycles", func(t *testing.T) {
		var a *Computed[int]
		a = NewComputed(func() int { return a.Read() })

		assert.PanicsWithValue(t, "sig: Detected cycle in computations.", func() {
			_ = a.Read()
		})
	})

	t.Run("should detect deep dependency cycles", func(t *testing.T) {
		var a, b, c, d *Computed[int]
		a = NewComputed(func() int { return b.Read() })
		b = NewComputed(func() int { return c.Read() })
		c = NewComputed(func() int { return d.Read() })
		d = NewComputed(func() int { return a.Read() })

		assert.PanicsWithValue(t, "sig: Detected cycle in computations.", func() {
			_ = a.Read()
		})
	})

	t.Run("should cache exceptions thrown until computed gets dirty again", func(t *testing.T) {
		toggle := NewSignal("KO")
		runs := 0
		c := NewComputed(func() string {
			runs++
			val := toggle.Read()
			if val == "KO" {
				panic("KO")
			}
			return val
		})

		assert.PanicsWithValue(t, "KO", func() { _ = c.Read() })
		assert.Equal(t, 1, runs)

		// Second Read() re-panics cached error without re-running computation!
		assert.PanicsWithValue(t, "KO", func() { _ = c.Read() })
		assert.Equal(t, 1, runs)

		toggle.Write("OK")
		assert.Equal(t, "OK", c.Read())
		assert.Equal(t, 2, runs)
	})

	t.Run("should not update dependencies of computations when dependencies don't change", func(t *testing.T) {
		source := NewSignal(0)
		isEven := NewComputed(func() bool { return source.Read()%2 == 0 })
		updateCounter := 0
		updateTracker := NewComputed(func() int {
			_ = isEven.Read()
			prev := updateCounter
			updateCounter++
			return prev
		})

		_ = updateTracker.Read()
		assert.Equal(t, 1, updateCounter)

		source.Write(1)
		_ = updateTracker.Read()
		assert.Equal(t, 2, updateCounter)

		// Another odd value -> isEven stays false -> updateTracker does NOT recompute
		source.Write(3)
		_ = updateTracker.Read()
		assert.Equal(t, 2, updateCounter)

		source.Write(4)
		_ = updateTracker.Read()
		assert.Equal(t, 3, updateCounter)
	})

	t.Run("should not mark dirty computed signals that are dirty already", func(t *testing.T) {
		scheduleCount := 0
		var pendingFlush func()
		rt := NewRuntime(RuntimeOptions{
			SingleThreaded: true,
			OnSchedule: func(flush func()) {
				scheduleCount++
				pendingFlush = flush
			},
		})
		defer rt.Dispose()

		source := rt.NewSignal("a")
		derived := rt.NewComputed(func() string { return strings.ToUpper(source.Read()) })
		rt.NewEffect(func() {
			_ = derived.Read()
		})
		assert.Equal(t, 0, scheduleCount)

		source.Write("b")
		assert.Equal(t, 1, scheduleCount)

		// Already dirty -> no duplicate schedule notification
		source.Write("c")
		assert.Equal(t, 1, scheduleCount)

		pendingFlush()
		assert.Equal(t, 1, scheduleCount)

		source.Write("d")
		assert.Equal(t, 2, scheduleCount)
	})

	t.Run("should allow local signal creation within computed", func(t *testing.T) {
		doubleCounter := NewComputed(func() int {
			counter := NewSignal(1)
			return counter.Read() * 2
		})

		assert.Equal(t, 2, doubleCounter.Read())
	})

	t.Run("should disallow writing to signals within computed", func(t *testing.T) {
		source := NewSignal(0)
		illegal := NewComputed(func() int {
			source.Write(1)
			return 0
		})

		assert.Panics(t, func() {
			_ = illegal.Read()
		})
		assert.Equal(t, 0, source.Read())
	})

	t.Run("should have String implementation with and without DebugName", func(t *testing.T) {
		counter := NewSignal(1)
		d1 := NewComputed(func() int { return counter.Read() * 2 })
		assert.Equal(t, "[Computed: 2]", d1.String())

		d2 := NewComputed(func() int { return counter.Read() * 2 }, SignalOptions[int]{DebugName: "double"})
		assert.Equal(t, "[Computed (double): 2]", d2.String())
		assert.Equal(t, "double", d2.node.DebugName())
	})

	t.Run("with custom equal: should cache exceptions thrown by equal", func(t *testing.T) {
		s := NewSignal(0)
		computedRunCount := 0
		equalRunCount := 0

		c := NewComputed(func() int {
			computedRunCount++
			return s.Read()
		}, SignalOptions[int]{
			Predicate: func(a, b int) bool {
				equalRunCount++
				panic("equal error")
			},
		})

		// equal() isn't run for initial computation
		assert.Equal(t, 0, c.Read())
		assert.Equal(t, 1, computedRunCount)
		assert.Equal(t, 0, equalRunCount)

		s.Write(1)

		assert.PanicsWithValue(t, "equal error", func() { _ = c.Read() })
		assert.Equal(t, 2, computedRunCount)
		assert.Equal(t, 1, equalRunCount)

		// Cached error re-panics without re-running compute or equal
		assert.PanicsWithValue(t, "equal error", func() { _ = c.Read() })
		assert.Equal(t, 2, computedRunCount)
		assert.Equal(t, 1, equalRunCount)
	})

	t.Run("with custom equal: should not track signal reads inside equal", func(t *testing.T) {
		value := NewSignal(1.0)
		epsilon := NewSignal(0.5)

		innerRunCount := 0
		equalRunCount := 0
		inner := NewComputed(func() float64 {
			innerRunCount++
			return value.Read()
		}, SignalOptions[float64]{
			Predicate: func(a, b float64) bool {
				equalRunCount++
				return math.Abs(a-b) < epsilon.Read()
			},
		})

		outerRunCount := 0
		outer := NewComputed(func() float64 {
			outerRunCount++
			return inner.Read()
		})

		assert.Equal(t, 1.0, outer.Read())
		assert.Equal(t, 1, innerRunCount)
		assert.Equal(t, 1, outerRunCount)

		// Difference 0.2 < epsilon (0.5) -> inner reruns, equal runs once, outer does not rerun
		value.Write(1.2)
		assert.Equal(t, 1.0, outer.Read())
		assert.Equal(t, 2, innerRunCount)
		assert.Equal(t, 1, equalRunCount)
		assert.Equal(t, 1, outerRunCount)

		// Changing epsilon must NOT trigger inner OR outer (neither tracked epsilon!)
		epsilon.Write(0.1)
		assert.Equal(t, 1.0, outer.Read())
		assert.Equal(t, 2, innerRunCount)
		assert.Equal(t, 1, equalRunCount)
		assert.Equal(t, 1, outerRunCount)
	})

	t.Run("with custom equal: should recover from exception", func(t *testing.T) {
		shouldThrow := true
		source := NewSignal(0)
		derived := NewComputed(source.Read, SignalOptions[int]{
			Predicate: func(a, b int) bool {
				if shouldThrow {
					panic("equal boom")
				}
				return a == b
			},
		})

		assert.Equal(t, 0, derived.Read())

		source.Write(1)
		assert.PanicsWithValue(t, "equal boom", func() { _ = derived.Read() })

		shouldThrow = false
		source.Write(2)
		assert.Equal(t, 2, derived.Read())
	})
}
