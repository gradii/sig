package sig

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"weak"

	"github.com/AnatoleLucet/sig/internal"
	"github.com/stretchr/testify/assert"
)

// Ported from Angular glitch_free_spec.ts, non_reactive_spec.ts, watch_spec.ts, and signal_graph_leak_spec.ts.

func TestPrimitive_GlitchFree(t *testing.T) {
	t.Run("should recompute only once for diamond dependency graph", func(t *testing.T) {
		fullRecompute := 0
		name := NewSignal("John Doe")
		first := NewComputed(func() string { return strings.Split(name.Read(), " ")[0] })
		last := NewComputed(func() string { return strings.Split(name.Read(), " ")[1] })
		full := NewComputed(func() string {
			fullRecompute++
			return fmt.Sprintf("%s/%s", first.Read(), last.Read())
		})

		assert.Equal(t, "John/Doe", full.Read())
		assert.Equal(t, 1, fullRecompute)

		name.Write("Bob Fisher")
		assert.Equal(t, "Bob/Fisher", full.Read())
		assert.Equal(t, 2, fullRecompute)
	})

	t.Run("should recompute only once for asymmetric direct + indirect diamond", func(t *testing.T) {
		a := NewSignal("a")
		b := NewComputed(func() string { return a.Read() + "b" })
		cRecompute := 0
		c := NewComputed(func() string {
			cRecompute++
			return fmt.Sprintf("%s|%s|%d", a.Read(), b.Read(), cRecompute)
		})

		assert.Equal(t, "a|ab|1", c.Read())

		a.Write("A")
		assert.Equal(t, "A|Ab|2", c.Read())
	})
}

func TestPrimitive_NonReactiveUntrack(t *testing.T) {
	t.Run("should read latest value from signal without tracking in computed or effect", func(t *testing.T) {
		counter := NewSignal(0)
		assert.Equal(t, 0, Untrack(counter.Read))
		counter.Write(1)
		assert.Equal(t, 1, Untrack(counter.Read))

		double := NewComputed(func() int { return Untrack(counter.Read) * 2 })
		assert.Equal(t, 2, double.Read())
		counter.Write(3)
		assert.Equal(t, 2, double.Read())

		var runLog []int
		o := NewOwner()
		defer o.Dispose()
		_ = o.Run(func() error {
			NewEffect(func() {
				runLog = append(runLog, Untrack(counter.Read))
			})
			return nil
		})
		assert.Equal(t, []int{3}, runLog)
		counter.Write(4)
		assert.Equal(t, []int{3}, runLog)
	})

	t.Run("should refresh stale computed value when read non-reactively", func(t *testing.T) {
		counter := NewSignal(0)
		double := NewComputed(func() int { return counter.Read() * 2 })

		assert.Equal(t, 0, Untrack(double.Read))
		counter.Write(2)
		assert.Equal(t, 4, Untrack(double.Read))
	})

	t.Run("should non-reactively read all signals accessed inside Untrack block", func(t *testing.T) {
		first := NewSignal("John")
		last := NewSignal("Doe")
		var runLog []string

		o := NewOwner()
		defer o.Dispose()
		_ = o.Run(func() error {
			NewEffect(func() {
				_ = Untrack(func() int {
					runLog = append(runLog, fmt.Sprintf("%s %s", first.Read(), last.Read()))
					return 0
				})
			})
			return nil
		})
		assert.Equal(t, []string{"John Doe"}, runLog)

		first.Write("Patricia")
		assert.Equal(t, []string{"John Doe"}, runLog)
		last.Write("Garcia")
		assert.Equal(t, []string{"John Doe"}, runLog)
	})
}

func TestPrimitive_WatchersAndDynamicLinkReuse(t *testing.T) {
	t.Run("should run once without dependencies and prune dynamic branch dependencies", func(t *testing.T) {
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		runs := 0
		rt.NewEffect(func() { runs++ })
		assert.Equal(t, 1, runs)

		countA := rt.NewSignal(0)
		countB := rt.NewSignal(100)
		useA := rt.NewSignal(true)
		var runLog []int

		rt.NewEffect(func() {
			if useA.Read() {
				runLog = append(runLog, countA.Read())
			} else {
				runLog = append(runLog, countB.Read())
			}
		})
		assert.Equal(t, []int{0}, runLog)

		countB.Update(func(v int) int { return v + 1 })
		assert.Equal(t, []int{0}, runLog)

		countA.Update(func(v int) int { return v + 1 })
		assert.Equal(t, []int{0, 1}, runLog)

		useA.Write(false)
		assert.Equal(t, []int{0, 1, 101}, runLog)

		countA.Update(func(v int) int { return v + 1 })
		assert.Equal(t, []int{0, 1, 101}, runLog)
	})

	t.Run("should not re-run effect when upstream computed value does not change", func(t *testing.T) {
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		source := rt.NewSignal(0)
		isEven := rt.NewComputed(func() bool { return source.Read()%2 == 0 })
		updateCounter := 0
		rt.NewEffect(func() {
			_ = isEven.Read()
			updateCounter++
		})
		assert.Equal(t, 1, updateCounter)

		source.Write(1)
		assert.Equal(t, 2, updateCounter)

		source.Write(3)
		assert.Equal(t, 2, updateCounter)

		source.Write(4)
		assert.Equal(t, 3, updateCounter)
	})

	t.Run("should forget one-shot cleanup function when effect re-runs without re-registering it", func(t *testing.T) {
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		source := rt.NewSignal(0)
		var seen []int
		rt.NewEffect(func() {
			val := source.Read()
			seen = append(seen, val)
			if val == 0 {
				rt.OnCleanup(func() {
					seen = seen[:0]
				})
			}
		})
		assert.Equal(t, []int{0}, seen)

		source.Write(2)
		assert.Equal(t, []int{2}, seen)

		source.Write(3)
		assert.Equal(t, []int{2, 3}, seen)
	})

	t.Run("should keep links alive in a dynamic graph when leading decoy link is dropped", func(t *testing.T) {
		// Exact port of watch_spec.ts:164-208
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		decoy := rt.NewSignal(0)
		dynamic := rt.NewSignal(0)
		trigger := rt.NewSignal(false)

		executed := 0
		rt.NewEffect(func() {
			if executed == 0 {
				_ = decoy.Read()
			}
			_ = dynamic.Read()
			_ = trigger.Read()
			executed++
		})
		assert.Equal(t, 1, executed)

		trigger.Write(true)
		assert.Equal(t, 2, executed)

		// decoy must be unlinked
		decoy.Update(func(v int) int { return v + 1 })
		assert.Equal(t, 2, executed)

		// dynamic must still be alive and tracked!
		dynamic.Update(func(v int) int { return v + 1 })
		assert.Equal(t, 3, executed)
	})

	t.Run("should keep links alive when retriggered by a signal write in the same epoch", func(t *testing.T) {
		// Exact port of watch_spec.ts:210-236
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		a := rt.NewSignal(0)
		trigger := rt.NewSignal(0)

		executed := 0
		rt.NewEffect(func() {
			if executed == 0 {
				_ = a.Read()
				a.Update(func(v int) int { return v + 1 })
			}
			_ = trigger.Read()
			executed++
		})
		assert.Equal(t, 2, executed)

		trigger.Update(func(v int) int { return v + 1 })
		assert.Equal(t, 3, executed)
	})

	t.Run("destroy: repeated Owner.Dispose runs cleanup only once and disconnects watcher", func(t *testing.T) {
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		counter := rt.NewSignal(0)
		cleanupRuns := 0
		effectRuns := 0

		o := rt.NewOwner()
		_ = o.Run(func() error {
			rt.NewEffect(func() {
				effectRuns++
				_ = counter.Read()
				rt.OnCleanup(func() { cleanupRuns++ })
			})
			return nil
		})
		assert.Equal(t, 1, effectRuns)

		o.Dispose()
		assert.Equal(t, 1, cleanupRuns)

		// Subsequent Dispose and upstream writes are no-ops
		o.Dispose()
		counter.Write(1)
		assert.Equal(t, 1, cleanupRuns)
		assert.Equal(t, 1, effectRuns)
	})
}

func setupDestroyedEffectWeakRef(source *Signal[int]) weak.Pointer[internal.Consumer] {
	o := NewOwner()
	var wp weak.Pointer[internal.Consumer]
	_ = o.Run(func() error {
		e := defaultPkgRuntime.rt.NewEffect(internal.EffectUser, func() {
			_ = source.Read()
		})
		wp = weak.Make(&e.Consumer)
		return nil
	})

	// Non-live computed that also reads source (exact port of signal_graph_leak_spec.ts:29-31)
	derived := NewComputed(func() int { return source.Read() + 1 })
	_ = derived.Read()

	o.Dispose()
	return wp
}

func setupNonLiveComputedWeakRef(source *Signal[int]) weak.Pointer[internal.Consumer] {
	derived := NewComputed(func() int { return source.Read() + 1 })
	_ = derived.Read()
	return weak.Make(&derived.node.Consumer)
}

func forceGC() {
	for range 4 {
		runtime.GC()
	}
}

func TestPrimitive_SignalGraphGCLeaks(t *testing.T) {
	t.Run("should GC a destroyed effect when a non-live computed reads the same producer", func(t *testing.T) {
		source := NewSignal(0)
		wp := setupDestroyedEffectWeakRef(source)

		forceGC()
		assert.Nil(t, wp.Value(), "destroyed effect Consumer must be collected by GC")
		runtime.KeepAlive(source)
	})

	t.Run("should GC destroyed effects across repeated create/destroy cycles", func(t *testing.T) {
		source := NewSignal(0)
		derived := NewComputed(func() int { return source.Read() + 1 })
		_ = derived.Read()

		refs := make([]weak.Pointer[internal.Consumer], 5)
		for i := range 5 {
			refs[i] = setupDestroyedEffectWeakRef(source)
		}

		forceGC()
		for i, wp := range refs {
			assert.Nilf(t, wp.Value(), "cycle %d destroyed effect must be collected by GC", i)
		}
		runtime.KeepAlive(source)
		runtime.KeepAlive(derived)
	})

	t.Run("should GC an unreferenced non-live computed reading a long-lived signal", func(t *testing.T) {
		source := NewSignal(42)
		wp := setupNonLiveComputedWeakRef(source)

		forceGC()
		assert.Nil(t, wp.Value(), "unreferenced non-live Computed must be collected by GC")
		runtime.KeepAlive(source)
	})
}
