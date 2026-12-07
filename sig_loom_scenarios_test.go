package sig

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Migrated from loom's Show / Own / Self test scenarios:
// Reusable *Owner across Dispose -> Run remount cycles, parent cascade disposal of remounted
// child Owners, and OnCleanup cancelling context.Context to unblock background goroutines.
func TestLoomScenario_OwnerReuseRemountAndSelfContextCancel(t *testing.T) {
	t.Run("Show pattern: reusable Owner Dispose -> Run remounts and cascades under parent Owner", func(t *testing.T) {
		parent := NewOwner()
		visible := NewSignal(false)
		innerCount := NewSignal(1)

		mounts := 0
		unmounts := 0
		var rendered []int

		require.NoError(t, parent.Run(func() error {
			branchOwner := NewOwner()
			mounted := false

			NewRenderEffect(func() {
				if !visible.Read() {
					if mounted {
						branchOwner.Dispose()
						mounted = false
					}
					return
				}
				if !mounted {
					mounted = true
					_ = branchOwner.Run(func() error {
						mounts++
						OnCleanup(func() { unmounts++ })
						NewRenderEffect(func() {
							rendered = append(rendered, innerCount.Read())
						})
						return nil
					})
				}
			})
			return nil
		}))

		assert.Equal(t, 0, mounts)
		assert.Empty(t, rendered)

		// Mount #1
		visible.Write(true)
		visible.Write(true) // unchanged -> must not remount
		assert.Equal(t, 1, mounts)
		assert.Equal(t, 0, unmounts)
		assert.Equal(t, []int{1}, rendered)

		innerCount.Write(2)
		assert.Equal(t, []int{1, 2}, rendered)

		// Hide -> disposes branchOwner (detaching from parent)
		visible.Write(false)
		assert.Equal(t, 1, unmounts)
		innerCount.Write(3) // unmounted -> must not fire inner effect
		assert.Equal(t, []int{1, 2}, rendered)

		// Mount #2 on the SAME branchOwner -> must re-attach to parent!
		visible.Write(true)
		assert.Equal(t, 2, mounts)
		assert.Equal(t, []int{1, 2, 3}, rendered)

		// Disposing parent MUST cascade-dispose the remounted branchOwner!
		parent.Dispose()
		assert.Equal(t, 2, unmounts)
		innerCount.Write(4)
		assert.Equal(t, []int{1, 2, 3}, rendered)
	})

	t.Run("Self pattern: OnCleanup cancels context.Context to wake background goroutines", func(t *testing.T) {
		visible := NewSignal(true)
		var wg sync.WaitGroup
		cancelled := false

		o := NewOwner()
		require.NoError(t, o.Run(func() error {
			branchOwner := NewOwner()
			NewRenderEffect(func() {
				if !visible.Read() {
					branchOwner.Dispose()
					return
				}
				_ = branchOwner.Run(func() error {
					ctx, cancel := context.WithCancel(context.Background())
					OnCleanup(cancel)

					wg.Add(1)
					go func() {
						defer wg.Done()
						<-ctx.Done()
						cancelled = true
					}()
					return nil
				})
			})
			return nil
		}))

		assert.False(t, cancelled)
		visible.Write(false)
		wg.Wait()
		assert.True(t, cancelled)
		o.Dispose()
	})
}

// Migrated from loom's Bind conditional nested RenderEffect scenarios.
func TestLoomScenario_ConditionalNestedRenderEffects(t *testing.T) {
	count := NewSignal(0)
	visible := NewSignal(true)

	rootCalls := 0
	innerCalls := 0
	innerCleanups := 0

	rootOwner := NewOwner()
	require.NoError(t, rootOwner.Run(func() error {
		NewRenderEffect(func() {
			rootCalls++
			if !visible.Read() {
				return
			}
			NewRenderEffect(func() {
				innerCalls++
				OnCleanup(func() { innerCleanups++ })
				_ = count.Read()
			})
		})
		return nil
	}))

	assert.Equal(t, 1, rootCalls)
	assert.Equal(t, 1, innerCalls)
	assert.Equal(t, 0, innerCleanups)

	count.Write(1)
	assert.Equal(t, 1, rootCalls)
	assert.Equal(t, 2, innerCalls)
	assert.Equal(t, 1, innerCleanups)

	// Unmount inner RenderEffect by flipping visible=false
	visible.Write(false)
	assert.Equal(t, 2, rootCalls)
	assert.Equal(t, 2, innerCalls)
	assert.Equal(t, 2, innerCleanups)

	// Updating count must NOT revive disposed inner RenderEffect
	count.Write(2)
	assert.Equal(t, 2, rootCalls)
	assert.Equal(t, 2, innerCalls)
	assert.Equal(t, 2, innerCleanups)

	rootOwner.Dispose()
}

// Migrated from loom's Context.BindProvider + Bind reactive context inheritance tests.
func TestLoomScenario_ReactiveContextInRenderEffect(t *testing.T) {
	ctx := NewContext[func() string](func() string { return "default" })
	val := NewSignal("initial")
	outerTick := NewSignal(0)

	var reads []string
	root := NewOwner()
	require.NoError(t, root.Run(func() error {
		NewRenderEffect(func() {
			_ = outerTick.Read()
			// Outside provider owner, context must still resolve to "default" on every re-run
			reads = append(reads, ctx.Value()())

			providerOwner := NewOwner()
			_ = providerOwner.Run(func() error {
				ctx.Set(val.Read)
				reads = append(reads, ctx.Value()())

				// Inner reactive consumer tracking val.Read through ctx.Value()()
				NewRenderEffect(func() {
					reads = append(reads, ctx.Value()())
				})
				return nil
			})
		})
		return nil
	}))

	assert.Equal(t, []string{"default", "initial", "initial"}, reads)

	// Because the outer RenderEffect also read ctx.Value()() (val.Read) inside providerOwner,
	// updating val re-runs the outer RenderEffect cleanly while preserving "default" outside providerOwner
	// (exact match with loom/components/signals_context_test.go:146).
	val.Write("updated")
	assert.Equal(t, []string{"default", "initial", "initial", "default", "updated", "updated"}, reads)

	// Re-running outer RenderEffect via outerTick recreates providerOwner without corrupting outer default context!
	outerTick.Write(1)
	assert.Equal(t, []string{"default", "initial", "initial", "default", "updated", "updated", "default", "updated", "updated"}, reads)

	root.Dispose()
}

// Migrated from loom's For & Keyed reconciliation scenarios (including slice signals and
// uncomparable item structs with func() fields, NewBatch + Untrack + Owner disposal inside RenderEffect).
func TestLoomScenario_ForAndKeyedListReconciliation(t *testing.T) {
	t.Run("For reconciliation: move items, update index signals, and dispose removed item owners", func(t *testing.T) {
		items := NewSignal([]string{"C", "D", "E"})

		type rowState struct {
			key   string
			owner *Owner
			index *Signal[int]
		}

		var rows []*rowState
		var activeLabels []string
		renderCalls := 0

		removeLabel := func(target string) {
			if idx := slices.Index(activeLabels, target); idx != -1 {
				activeLabels = slices.Delete(activeLabels, idx, idx+1)
			}
		}

		root := NewOwner()
		require.NoError(t, root.Run(func() error {
			renderOwner := NewOwner()
			NewRenderEffect(func() {
				nextItems := items.Read()
				_ = renderOwner.Run(func() error {
					if len(nextItems) == 0 {
						renderOwner.Dispose()
						rows = nil
						return nil
					}

					byKey := make(map[string]*rowState, len(rows))
					for _, r := range rows {
						byKey[r.key] = r
					}

					nextRows := make([]*rowState, len(nextItems))
					NewBatch(func() {
						for i, k := range nextItems {
							if existing, ok := byKey[k]; ok {
								delete(byKey, k)
								existing.index.Write(i)
								nextRows[i] = existing
							} else {
								idxSig := NewSignal(i)
								itemOwner := NewOwner()
								keyCopy := k
								_ = itemOwner.Run(func() error {
									renderCalls++
									var currentLabel string
									NewRenderEffect(func() {
										if currentLabel != "" {
											removeLabel(currentLabel)
										}
										currentLabel = fmt.Sprintf("%s@%d", keyCopy, idxSig.Read())
										activeLabels = append(activeLabels, currentLabel)
									})
									OnCleanup(func() {
										if currentLabel != "" {
											removeLabel(currentLabel)
										}
									})
									return nil
								})
								nextRows[i] = &rowState{key: k, owner: itemOwner, index: idxSig}
							}
						}
						for _, removed := range byKey {
							removed.owner.Dispose()
						}
					})

					rows = nextRows
					return nil
				})
			})
			return nil
		}))

		assert.Equal(t, 3, renderCalls)
		assert.Equal(t, []string{"C@0", "D@1", "E@2"}, activeLabels)

		// Prepend A, B and remove D -> C and E survive without re-running item setup, indices update!
		items.Write([]string{"A", "B", "C", "E"})
		assert.Equal(t, 5, renderCalls)
		assert.ElementsMatch(t, []string{"A@0", "B@1", "C@2", "E@3"}, activeLabels)

		// Empty list -> disposes renderOwner, then re-populate reuses renderOwner!
		items.Write([]string{})
		assert.Empty(t, activeLabels)

		items.Write([]string{"X"})
		assert.Equal(t, []string{"X@0"}, activeLabels)

		root.Dispose()
		assert.Empty(t, activeLabels)
	})

	t.Run("Keyed reconciliation with uncomparable struct{name; fn} and disposed child reactive signal isolation", func(t *testing.T) {
		type uncomparableItem struct {
			name string
			fn   func()
		}

		items := NewSignal([]uncomparableItem{
			{name: "A", fn: func() {}},
			{name: "B", fn: func() {}},
			{name: "C", fn: func() {}},
		})

		var itemSigs []*Signal[uncomparableItem]
		var itemOwners []*Owner
		var localTriggers []*Signal[int]
		var localEffectRuns []int
		cleanups := 0

		renderOwner := NewOwner()
		root := NewOwner()
		require.NoError(t, root.Run(func() error {
			NewRenderEffect(func() {
				list := items.Read()
				_ = renderOwner.Run(func() error {
					NewBatch(func() {
						// Update surviving prefix, dispose trimmed tail
						common := min(len(itemSigs), len(list))
						for i := range common {
							cur := Untrack(itemSigs[i].Read)
							if cur.name != list[i].name {
								itemSigs[i].Write(list[i])
							}
						}
						for i := len(list); i < len(itemOwners); i++ {
							itemOwners[i].Dispose()
						}
						if len(list) < len(itemSigs) {
							itemSigs = itemSigs[:len(list)]
							itemOwners = itemOwners[:len(list)]
						}
						for i := len(itemSigs); i < len(list); i++ {
							s := NewSignal(list[i])
							trig := NewSignal(0)
							o := NewOwner()
							slot := len(localEffectRuns)
							localEffectRuns = append(localEffectRuns, 0)
							localTriggers = append(localTriggers, trig)

							_ = o.Run(func() error {
								OnCleanup(func() { cleanups++ })
								NewRenderEffect(func() {
									_ = s.Read()
									_ = trig.Read()
									localEffectRuns[slot]++
								})
								return nil
							})
							itemSigs = append(itemSigs, s)
							itemOwners = append(itemOwners, o)
						}
					})
					return nil
				})
			})
			return nil
		}))

		assert.Equal(t, []int{1, 1, 1}, localEffectRuns)

		// Trim item C -> C's owner is disposed inside NewBatch inside RenderEffect!
		items.Write([]uncomparableItem{
			{name: "A", fn: func() {}},
			{name: "B", fn: func() {}},
		})
		assert.Equal(t, 1, cleanups)
		assert.Equal(t, []int{1, 1, 1}, localEffectRuns)

		// Writing to disposed item C's local signal must NEVER trigger C's RenderEffect!
		localTriggers[2].Write(99)
		assert.Equal(t, []int{1, 1, 1}, localEffectRuns)

		// Writing to surviving item A's local signal DOES trigger A's RenderEffect!
		localTriggers[0].Write(1)
		assert.Equal(t, []int{2, 1, 1}, localEffectRuns)

		root.Dispose()
	})
}

// Migrated from loom's signals.Mutable (Predicate: always-false for in-place mutations).
func TestLoomScenario_MutableAlwaysFalsePredicate(t *testing.T) {
	type state struct {
		items []int
	}

	s := NewSignal(state{items: []int{1, 2}}, SignalOptions[state]{
		Predicate: func(a, b state) bool { return false },
	})

	sum := NewComputed(func() int {
		total := 0
		for _, v := range s.Read().items {
			total += v
		}
		return total
	})
	assert.Equal(t, 3, sum.Read())

	// Mutate slice backing array in place and write back
	cur := s.Read()
	cur.items[0] = 10
	s.Write(cur)
	assert.Equal(t, 12, sum.Read())
}
