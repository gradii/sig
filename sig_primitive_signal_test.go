package sig

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Ported from Angular packages/core/test/signals/signal_spec.ts + steady-state 0-alloc Vec3 pipeline tests.
func TestPrimitive_Signals(t *testing.T) {
	t.Run("should be a getter which reflects the set value", func(t *testing.T) {
		state := NewSignal(false)
		assert.False(t, state.Read())
		state.Write(true)
		assert.True(t, state.Read())
	})

	t.Run("should accept update function to set new value based on the previous one", func(t *testing.T) {
		counter := NewSignal(0)
		assert.Equal(t, 0, counter.Read())

		counter.Update(func(c int) int { return c + 1 })
		assert.Equal(t, 1, counter.Read())
	})

	t.Run("should not update signal when new value is equal to the previous one", func(t *testing.T) {
		state := NewSignal("aaa", SignalOptions[string]{
			Predicate: func(a, b string) bool { return len(a) == len(b) },
		})
		assert.Equal(t, "aaa", state.Read())

		state.Write("bbb")
		assert.Equal(t, "aaa", state.Read())

		state.Update(func(string) string { return "ccc" })
		assert.Equal(t, "aaa", state.Read())

		state.Write("d")
		assert.Equal(t, "d", state.Read())
	})

	t.Run("should not propagate change when the new signal value is equal to the previous one", func(t *testing.T) {
		state := NewSignal("aaa", SignalOptions[string]{
			Predicate: func(a, b string) bool { return len(a) == len(b) },
		})
		upper := NewComputed(func() string { return strings.ToUpper(state.Read()) })

		state.Write("bbb")
		assert.Equal(t, "AAA", upper.Read())

		state.Update(func(string) string { return "ccc" })
		assert.Equal(t, "AAA", upper.Read())

		state.Write("d")
		assert.Equal(t, "D", upper.Read())
	})

	t.Run("should consider pointer objects as equal based on their identity with the default equality function", func(t *testing.T) {
		type obj struct{ id int }
		stateValue := &obj{id: 1}
		state := NewSignal(stateValue)
		computeCount := 0
		derived := NewComputed(func() string {
			_ = state.Read()
			computeCount++
			return fmt.Sprintf("object:%d", computeCount)
		})
		assert.Equal(t, "object:1", derived.Read())

		// Same pointer instance -> NO change notification
		state.Write(stateValue)
		assert.Equal(t, "object:1", derived.Read())

		// Different pointer instance -> change notification
		stateValue = &obj{id: 1}
		state.Write(stateValue)
		assert.Equal(t, "object:2", derived.Read())

		// Same pointer instance again -> NO change notification
		state.Write(stateValue)
		assert.Equal(t, "object:2", derived.Read())
	})

	t.Run("should invoke custom equality function even if old / new references are the same", func(t *testing.T) {
		type box struct{ value int }
		st := &box{value: 0}
		stateSignal := NewSignal(st, SignalOptions[*box]{
			Predicate: func(a, b *box) bool { return false },
		})

		computeCount := 0
		derived := NewComputed(func() string {
			v := stateSignal.Read().value
			computeCount++
			return fmt.Sprintf("%d:%d", v, computeCount)
		})

		assert.Equal(t, "0:1", derived.Read())

		stateSignal.Write(st)
		assert.Equal(t, "0:2", derived.Read())

		stateSignal.Update(func(s *box) *box { return s })
		assert.Equal(t, "0:3", derived.Read())
	})

	t.Run("should allow converting writable signals to their readonly counterpart", func(t *testing.T) {
		counter := NewSignal(0)
		readOnlyCounter := counter.AsReadonly()

		double := NewComputed(func() int { return readOnlyCounter.Read() * 2 })
		assert.Equal(t, 0, double.Read())

		counter.Write(2)
		assert.Equal(t, 4, double.Read())
	})

	t.Run("should have String implementation with and without DebugName", func(t *testing.T) {
		s1 := NewSignal(false)
		assert.Equal(t, "[Signal: false]", s1.String())

		s2 := NewSignal(false, SignalOptions[bool]{DebugName: "state"})
		assert.Equal(t, "[Signal (state): false]", s2.String())
		assert.Equal(t, "[Signal (state): false]", s2.AsReadonly().String())
		assert.Equal(t, "state", s2.node.DebugName())
	})

	t.Run("optimizations: should not repeatedly poll status of a non-live node if no signals have changed", func(t *testing.T) {
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		unrelated := rt.NewSignal(0)
		source := rt.NewSignal(1)
		computations := 0
		derived := rt.NewComputed(func() int {
			computations++
			return source.Read() * 2
		})

		assert.Equal(t, 2, derived.Read())
		assert.Equal(t, 1, computations)

		// Forcibly increment source's internal version without bumping Runtime epoch.
		source.node.ForceIncrementVersion()

		// Because no signal Write bumped rt.Epoch(), derived short-circuits polling via lastCleanEpoch!
		assert.Equal(t, 2, derived.Read())
		assert.Equal(t, 1, computations)

		// Bumping unrelated increments rt.Epoch(), causing derived to poll on next Read and observe forced version bump.
		unrelated.Write(1)
		assert.Equal(t, 2, derived.Read())
		assert.Equal(t, 2, computations)
	})

	t.Run("steady-state Vec3 Signal -> Computed -> RenderEffect pipeline allocates 0 B/op and 0 allocs/op", func(t *testing.T) {
		type Vec3 struct {
			X, Y, Z float64
		}

		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		pos := rt.NewSignal(Vec3{1, 2, 3})
		scaled := rt.NewComputed(func() Vec3 {
			p := pos.Read()
			return Vec3{p.X * 2, p.Y * 2, p.Z * 2}
		})
		var rendered Vec3
		rt.NewRenderEffect(func() {
			rendered = scaled.Read()
		})
		assert.Equal(t, Vec3{2, 4, 6}, rendered)

		// Warm up 1 update so double-buffered EffectQueue spare slice is initialized.
		pos.Write(Vec3{2, 3, 4})
		assert.Equal(t, Vec3{4, 6, 8}, rendered)

		step := 10.0
		allocs := testing.AllocsPerRun(500, func() {
			step += 1.0
			pos.Write(Vec3{step, step + 1, step + 2})
		})
		assert.Equal(t, 0.0, allocs, "steady-state SingleThreaded Vec3 reactive pipeline must be 0 allocs/op")
		assert.Equal(t, Vec3{step * 2, (step + 1) * 2, (step + 2) * 2}, rendered)
	})
}

func BenchmarkZeroAllocVec3Pipeline(b *testing.B) {
	type Vec3 struct {
		X, Y, Z float64
	}

	rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
	defer rt.Dispose()

	pos := rt.NewSignal(Vec3{1, 2, 3})
	scaled := rt.NewComputed(func() Vec3 {
		p := pos.Read()
		return Vec3{p.X * 2, p.Y * 2, p.Z * 2}
	})
	var sink Vec3
	rt.NewRenderEffect(func() {
		sink = scaled.Read()
	})
	pos.Write(Vec3{2, 3, 4})

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		f := float64(i)
		pos.Write(Vec3{f, f + 1, f + 2})
	}
	_ = sink
}
