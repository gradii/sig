package sig

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/linked_signal_spec.ts
func TestPrimitive_LinkedSignal(t *testing.T) {
	t.Run("should conform to the writable signals contract (WithPrev and shorthand)", func(t *testing.T) {
		src := NewSignal("foo")
		firstLetter := NewLinkedSignalWithPrev(src.Read, func(s string, _ *LinkedPrevious[string, string]) string {
			return s[:1]
		})

		firstLetter.Write("a")
		assert.Equal(t, "a", firstLetter.Read())

		firstLetter.Update(func(string) string { return "b" })
		assert.Equal(t, "b", firstLetter.Read())

		ro := firstLetter.AsReadonly()
		assert.Equal(t, "b", ro.Read())
		firstLetter.Write("c")
		assert.Equal(t, "c", ro.Read())
		assert.Equal(t, "[LinkedSignal: c]", firstLetter.String())

		// Shorthand
		str := NewSignal("foo")
		short := NewLinkedSignal(func() string { return str.Read()[:1] })
		short.Write("a")
		assert.Equal(t, "a", short.Read())
		short.Update(func(string) string { return "b" })
		assert.Equal(t, "b", short.Read())
		shortRO := short.AsReadonly()
		assert.Equal(t, "b", shortRO.Read())
		short.Write("c")
		assert.Equal(t, "c", shortRO.Read())
	})

	t.Run("should support DebugName in WithPrev and shorthand options", func(t *testing.T) {
		options := NewSignal([]string{"apple", "banana", "fig"})
		choice := NewLinkedSignalWithPrev(
			options.Read,
			func(opts []string, _ *LinkedPrevious[[]string, string]) string { return opts[0] },
			LinkedSignalOptions[string]{DebugName: "TestChoice"},
		)
		assert.Equal(t, "apple", choice.Read())
		assert.Equal(t, "[LinkedSignal (TestChoice): apple]", choice.String())

		shortChoice := NewLinkedSignal(
			func() string { return "apple" },
			LinkedSignalOptions[string]{DebugName: "TestChoice"},
		)
		assert.Equal(t, "[LinkedSignal (TestChoice): apple]", shortChoice.String())
	})

	t.Run("should update when the source changes", func(t *testing.T) {
		options := NewSignal([]string{"apple", "banana", "fig"})
		choice := NewLinkedSignalWithPrev(
			options.Read,
			func(opts []string, _ *LinkedPrevious[[]string, string]) string { return opts[0] },
		)

		assert.Equal(t, "apple", choice.Read())

		choice.Write("fig")
		assert.Equal(t, "fig", choice.Read())

		options.Write([]string{"orange", "apple", "pomegranate"})
		assert.Equal(t, "orange", choice.Read())
	})

	t.Run("should expose previous value and previous source in computation function", func(t *testing.T) {
		// Preserve selection if still present in new options
		options := NewSignal([]string{"apple", "banana", "fig"})
		choice := NewLinkedSignalWithPrev(
			options.Read,
			func(opts []string, prev *LinkedPrevious[[]string, string]) string {
				if prev != nil && slices.Contains(opts, prev.Value) {
					return prev.Value
				}
				return opts[0]
			},
		)

		assert.Equal(t, "apple", choice.Read())
		options.Write([]string{"orange", "apple", "pomegranate"})
		assert.Equal(t, "apple", choice.Read())

		// Track moved index using prev.Source[prev.Value] in a larger Computed graph
		options2 := NewSignal([]string{"apple", "banana", "fig"})
		idxChoice := NewLinkedSignalWithPrev(
			options2.Read,
			func(opts []string, prev *LinkedPrevious[[]string, int]) int {
				if prev != nil {
					prevItem := prev.Source[prev.Value]
					if newIdx := slices.Index(opts, prevItem); newIdx != -1 {
						return newIdx
					}
				}
				return 0
			},
		)
		doubleChoice := NewComputed(func() int { return idxChoice.Read() * 2 })

		assert.Equal(t, 0, doubleChoice.Read())

		idxChoice.Write(2) // "fig"
		options2.Write([]string{"banana", "fig", "apple"})
		assert.Equal(t, 2, doubleChoice.Read())
		assert.Equal(t, 1, idxChoice.Read())
	})

	t.Run("should not update value if new choice is considered equal to previous one", func(t *testing.T) {
		counter := NewSignal(0)
		choice := NewLinkedSignalWithPrev(
			counter.Read,
			func(c int, _ *LinkedPrevious[int, int]) int { return c },
			LinkedSignalOptions[int]{
				Predicate: func(a, b int) bool { return true },
			},
		)

		assert.Equal(t, 0, choice.Read())

		counter.Update(func(c int) int { return c + 1 })
		assert.Equal(t, 0, choice.Read())

		choice.Write(10)
		assert.Equal(t, 0, choice.Read())
	})

	t.Run("should panic from Update without calling updater if current computation state is an error", func(t *testing.T) {
		source := NewLinkedSignal(func() int {
			panic("failure")
		})

		updaterRan := false
		assert.PanicsWithValue(t, "failure", func() {
			source.Update(func(int) int {
				updaterRan = true
				return 0
			})
		})
		assert.False(t, updaterRan)
	})

	t.Run("should not recompute downstream dependencies when computed value equals currently set value", func(t *testing.T) {
		source := NewSignal(0)
		isEven := NewLinkedSignal(func() bool { return source.Read()%2 == 0 })

		updateCounter := 0
		updateTracker := NewComputed(func() int {
			_ = isEven.Read()
			prev := updateCounter
			updateCounter++
			return prev
		})

		_ = updateTracker.Read()
		assert.Equal(t, 1, updateCounter)
		assert.True(t, isEven.Read())

		isEven.Write(false)
		_ = updateTracker.Read()
		assert.Equal(t, 2, updateCounter)

		// Setting source=1 computes isEven=false, matching manually set false -> downstream must NOT recompute!
		source.Write(1)
		_ = updateTracker.Read()
		assert.Equal(t, 2, updateCounter)

		source.Write(4)
		_ = updateTracker.Read()
		assert.Equal(t, 3, updateCounter)
	})

	t.Run("should honor explicit set/update precedence over pending source changes (non-live and live)", func(t *testing.T) {
		checkPrecedence := func(withLiveEffect bool) {
			rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
			defer rt.Dispose()

			counter := rt.NewSignal(0)
			options := rt.NewSignal([]string{"apple", "banana", "fig"})
			choice := rt.NewLinkedSignal(func() string { return options.Read()[0] })
			assert.Equal(t, "apple", choice.Read())

			if withLiveEffect {
				// Deferred scheduler simulates queued live watcher as in Angular testingEffect
				rtScheduled := NewRuntime(RuntimeOptions{
					SingleThreaded: true,
					OnSchedule:     func(func()) {},
				})
				defer rtScheduled.Dispose()
				counter = rtScheduled.NewSignal(0)
				options = rtScheduled.NewSignal([]string{"apple", "banana", "fig"})
				choice = rtScheduled.NewLinkedSignal(func() string { return options.Read()[0] })
				assert.Equal(t, "apple", choice.Read())
				rtScheduled.NewEffect(func() { _ = choice.Read() })
			}

			// Source has pending changes, then explicit Write overrides it
			options.Write([]string{"orange", "apple", "pomegranate"})
			choice.Write("watermelon")
			counter.Update(func(c int) int { return c + 1 })
			assert.Equal(t, "watermelon", choice.Read())

			// Explicit Write followed by source change -> source change wins
			choice.Write("persimmon")
			options.Write([]string{"apple", "banana", "fig"})
			assert.Equal(t, "apple", choice.Read())

			// Source change followed by Update -> Update pulls latest source ("orange") first!
			options.Write([]string{"orange", "apple", "pomegranate"})
			choice.Update(strings.ToUpper)
			assert.Equal(t, "ORANGE", choice.Read())
		}

		checkPrecedence(false)
		checkPrecedence(true)
	})

	t.Run("should capture linked signal dependencies even if value is set before initial read", func(t *testing.T) {
		options := NewSignal([]string{"apple", "banana", "fig"})
		choice := NewLinkedSignal(func() string { return options.Read()[0] })

		choice.Write("watermelon")
		assert.Equal(t, "watermelon", choice.Read())

		options.Write([]string{"orange", "apple", "pomegranate"})
		assert.Equal(t, "orange", choice.Read())
	})

	t.Run("should pull latest dependency values before state update", func(t *testing.T) {
		options := NewSignal([]string{"apple", "banana", "fig"})
		choice := NewLinkedSignal(func() string { return options.Read()[0] })

		choice.Update(strings.ToUpper)
		assert.Equal(t, "APPLE", choice.Read())
	})

	t.Run("should reset error state after manual state update and after upstream recovery", func(t *testing.T) {
		choice := NewLinkedSignal(func() string {
			panic("Can't compute")
		})
		assert.PanicsWithValue(t, "Can't compute", func() { _ = choice.Read() })

		choice.Write("explicit")
		assert.Equal(t, "explicit", choice.Read())

		// Upstream error recovery
		shouldThrow := NewSignal(true)
		state := NewLinkedSignal(func() string {
			if shouldThrow.Read() {
				panic("computation failed")
			}
			return "ok"
		})
		assert.PanicsWithValue(t, "computation failed", func() { _ = state.Read() })

		shouldThrow.Write(false)
		assert.Equal(t, "ok", state.Read())
	})

	t.Run("with custom equal: exception caching, untracked reads, and nil previous after error recovery", func(t *testing.T) {
		// 1. Cache exceptions thrown by equal
		s := NewSignal(0)
		computedRuns, equalRuns := 0, 0
		c := NewLinkedSignal(func() int {
			computedRuns++
			return s.Read()
		}, LinkedSignalOptions[int]{
			Predicate: func(a, b int) bool {
				equalRuns++
				panic("equal")
			},
		})
		assert.Equal(t, 0, c.Read())
		assert.Equal(t, 1, computedRuns)
		assert.Equal(t, 0, equalRuns)

		s.Write(1)
		assert.PanicsWithValue(t, "equal", func() { _ = c.Read() })
		assert.Equal(t, 2, computedRuns)
		assert.Equal(t, 1, equalRuns)
		assert.PanicsWithValue(t, "equal", func() { _ = c.Read() })
		assert.Equal(t, 2, computedRuns)
		assert.Equal(t, 1, equalRuns)

		// 2. Do not track signal reads inside equal
		val := NewSignal(1.0)
		eps := NewSignal(0.5)
		inRuns, eqRuns, outRuns := 0, 0, 0
		inner := NewLinkedSignal(func() float64 {
			inRuns++
			return val.Read()
		}, LinkedSignalOptions[float64]{
			Predicate: func(a, b float64) bool {
				eqRuns++
				return math.Abs(a-b) < eps.Read()
			},
		})
		outer := NewLinkedSignal(func() float64 {
			outRuns++
			return inner.Read()
		})
		assert.Equal(t, 1.0, outer.Read())
		val.Write(1.2)
		assert.Equal(t, 1.0, outer.Read())
		assert.Equal(t, 2, inRuns)
		assert.Equal(t, 1, eqRuns)
		assert.Equal(t, 1, outRuns)

		eps.Write(0.1)
		assert.Equal(t, 1.0, outer.Read())
		assert.Equal(t, 2, inRuns)
		assert.Equal(t, 1, eqRuns)
		assert.Equal(t, 1, outRuns)

		// 3. Recovering from error passes prev == nil
		throwEq := true
		src := NewSignal(0)
		derived := NewLinkedSignalWithPrev(
			src.Read,
			func(v int, prev *LinkedPrevious[int, string]) string {
				return fmt.Sprintf("%d, hasPrevious: %v", v, prev != nil)
			},
			LinkedSignalOptions[string]{
				Predicate: func(a, b string) bool {
					if throwEq {
						panic("equal")
					}
					return a == b
				},
			},
		)
		assert.Equal(t, "0, hasPrevious: false", derived.Read())
		src.Write(1)
		assert.PanicsWithValue(t, "equal", func() { _ = derived.Read() })

		throwEq = false
		src.Write(2)
		assert.Equal(t, "2, hasPrevious: false", derived.Read())
	})

	t.Run("with custom Set interceptor: routing to source and untracking Update inside Effect", func(t *testing.T) {
		var customCalls []int
		source := NewSignal(10)
		derived := NewLinkedSignal(func() int { return source.Read() * 2 }, LinkedSignalOptions[int]{
			Set: func(value int, rawSet func(int)) {
				customCalls = append(customCalls, value)
				rawSet(value)
			},
		})

		assert.Equal(t, 20, derived.Read())
		derived.Write(30)
		assert.Equal(t, []int{30}, customCalls)
		assert.Equal(t, 30, derived.Read())

		derived.Update(func(v int) int { return v + 5 })
		assert.Equal(t, []int{30, 35}, customCalls)
		assert.Equal(t, 35, derived.Read())

		// Two-way Celsius <-> Fahrenheit routing
		tempC := NewSignal(0.0)
		tempF := NewLinkedSignal(func() float64 { return (tempC.Read()*9)/5 + 32 }, LinkedSignalOptions[float64]{
			Set: func(valF float64, _ func(float64)) {
				tempC.Write(((valF - 32) * 5) / 9)
			},
		})
		assert.Equal(t, 32.0, tempF.Read())
		tempF.Write(212.0)
		assert.Equal(t, 100.0, tempC.Read())
		assert.Equal(t, 212.0, tempF.Read())

		// Untracking current value read during Update() inside an Effect
		src2 := NewSignal(10)
		derived2 := NewLinkedSignal(func() int { return src2.Read() * 2 }, LinkedSignalOptions[int]{
			Set: func(value int, rawSet func(int)) {
				rawSet(value)
			},
		})
		var effectRuns []int
		trigger := NewSignal(0)
		o := NewOwner()
		defer o.Dispose()
		_ = o.Run(func() error {
			NewEffect(func() {
				_ = trigger.Read()
				derived2.Update(func(v int) int { return v + 1 })
				effectRuns = append(effectRuns, Untrack(derived2.Read))
			})
			return nil
		})
		assert.Equal(t, 21, derived2.Read())
		assert.Equal(t, []int{21}, effectRuns)

		trigger.Write(1)
		assert.Equal(t, 22, derived2.Read())
		assert.Equal(t, []int{21, 22}, effectRuns)
	})
}
