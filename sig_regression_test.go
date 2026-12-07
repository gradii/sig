package sig

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runWithTimeout(t *testing.T, timeout time.Duration, label string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("deadlock / timeout (%v) in %s", timeout, label)
	}
}

// 1. Regression for original Owner RLock write races & child unlinking & sibling panic bubbling.
func TestRegression_OwnerRacesUnlinkAndPanicBubbling(t *testing.T) {
	t.Run("concurrent Owner lifecycle operations have zero data races", func(t *testing.T) {
		if runtime.GOARCH == "wasm" {
			t.Skip("skipping heavy goroutine race stress on wasm")
		}

		rt := NewRuntime()
		defer rt.Dispose()

		parent := rt.NewOwner()
		sig := rt.NewSignal(0)

		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				for j := range 100 {
					var child *Owner
					_ = parent.Run(func() error {
						child = rt.NewOwner()
						child.OnCleanup(func() {})
						_ = rt.NewComputed(func() int { return sig.Read() + j })
						return nil
					})
					for range parent.owner.Children() {
					}
					if (i+j)%2 == 0 && child != nil {
						child.Dispose()
					} else {
						parent.Dispose()
					}
				}
			})
		}
		wg.Go(func() {
			for j := range 200 {
				sig.Write(j)
			}
		})
		wg.Wait()
	})

	t.Run("direct child.Dispose detaches child from parent linked list", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		parent := rt.NewOwner()
		var c1, c2, c3 *Owner
		require.NoError(t, parent.Run(func() error {
			c1 = rt.NewOwner()
			c2 = rt.NewOwner()
			c3 = rt.NewOwner()
			return nil
		}))

		countChildren := func(o *Owner) int {
			n := 0
			for range o.owner.Children() {
				n++
			}
			return n
		}

		assert.Equal(t, 3, countChildren(parent))
		c2.Dispose()
		assert.Equal(t, 2, countChildren(parent))
		c1.Dispose()
		c3.Dispose()
		assert.Equal(t, 0, countChildren(parent))
	})

	t.Run("child cleanup panic bubbles to parent OnError without skipping sibling disposal", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		parent := rt.NewOwner()
		var caught []string
		var log []string

		parent.OnError(func(err any) {
			caught = append(caught, fmt.Sprint(err))
		})

		require.NoError(t, parent.Run(func() error {
			c1 := rt.NewOwner()
			c1.OnCleanup(func() {
				log = append(log, "c1 cleanup")
			})

			c2 := rt.NewOwner()
			c2.OnCleanup(func() {
				log = append(log, "c2 cleanup panic")
				panic("c2 boom")
			})

			parent.OnCleanup(func() {
				log = append(log, "parent cleanup")
			})
			return nil
		}))

		parent.Dispose()

		assert.Equal(t, []string{"c2 boom"}, caught)
		// LIFO child order: c2 panics (caught by parent.OnError), c1 and parent still dispose cleanly.
		assert.Equal(t, []string{"c2 cleanup panic", "c1 cleanup", "parent cleanup"}, log)
		count := 0
		for range parent.owner.Children() {
			count++
		}
		assert.Equal(t, 0, count)
	})
	t.Run("Computed disposing nested Effect on recompute does not deadlock or race", func(t *testing.T) {
		runWithTimeout(t, 2*time.Second, "Computed disposing nested Effect", func() {
			rt := NewRuntime()
			defer rt.Dispose()

			count := rt.NewSignal(1)
			nestedCleanups := 0
			nestedRuns := 0

			double := rt.NewComputed(func() int {
				rt.NewEffect(func() {
					nestedRuns++
					_ = count.Read()
					rt.OnCleanup(func() {
						nestedCleanups++
					})
				})
				return count.Read() * 2
			})

			assert.Equal(t, 2, double.Read())
			assert.Equal(t, 1, nestedRuns)
			assert.Equal(t, 0, nestedCleanups)

			// Previously in v0.1.0, count.Write(10) put BOTH double and its nested effect in heap,
			// and recomputing double under r.mu deadlocked/corrupted heap when disposing nested effect!
			count.Write(10)
			assert.Equal(t, 20, double.Read())
			assert.Equal(t, 2, nestedRuns)
			assert.Equal(t, 1, nestedCleanups)
		})
	})

	t.Run("shared defaultRuntime concurrent Signal.Write Computed.Read and OnSettled stress", func(t *testing.T) {
		if runtime.GOARCH == "wasm" {
			t.Skip("skipping multi-goroutine stress test on wasm")
		}

		o := NewOwner()
		defer o.Dispose()

		s1 := NewSignal(0)
		s2 := NewSignal(0)
		var sum *Computed[int]
		effectCalls := atomic.Int64{}
		settledCalls := atomic.Int64{}

		require.NoError(t, o.Run(func() error {
			sum = NewComputed(func() int {
				return s1.Read() + s2.Read()
			})
			NewEffect(func() {
				_ = sum.Read()
				effectCalls.Add(1)
			})
			return nil
		}))

		var wg sync.WaitGroup
		for g := range 6 {
			wg.Go(func() {
				for i := 1; i <= 80; i++ {
					OnSettled(func() {
						settledCalls.Add(1)
					})
					if g%2 == 0 {
						s1.Write(g*100 + i)
					} else {
						s2.Write(g*100 + i)
					}
					_ = sum.Read()
				}
			})
		}
		wg.Wait()

		assert.Equal(t, s1.Read()+s2.Read(), sum.Read())
		assert.Greater(t, effectCalls.Load(), int64(1))
		assert.Equal(t, int64(480), settledCalls.Load())
	})
}

// 2. Regression for all 3 deadlocks + GOMAXPROCS=1 blocking reentrantMutex + lower-height bucket write.
func TestRegression_DeadlocksAndReentrancy(t *testing.T) {
	t.Run("OnSettled OnUserSettled OnRenderSettled writing to Signal does not deadlock and flushes immediately", func(t *testing.T) {
		runWithTimeout(t, 2*time.Second, "OnSettled signal write", func() {
			rt := NewRuntime()
			defer rt.Dispose()

			s := rt.NewSignal(0)
			var seen []int
			rt.NewEffect(func() {
				seen = append(seen, s.Read())
			})

			var settledObserved int
			rt.OnSettled(func() {
				if s.Read() == 1 {
					s.Write(2)
					// Synchronous write inside OnSettled must already have flushed s=2!
					settledObserved = seen[len(seen)-1]
				}
			})

			s.Write(1)
			assert.Equal(t, []int{0, 1, 2}, seen)
			assert.Equal(t, 2, settledObserved)
		})
	})

	t.Run("NewComputed writing to higher and lower height Signals does not deadlock or strand buckets", func(t *testing.T) {
		runWithTimeout(t, 2*time.Second, "NewComputed writing to low-height signal", func() {
			rt := NewRuntime()
			defer rt.Dispose()

			// Build a height-4 chain: root -> c1 -> c2 -> c3 (writes lowSig)
			root := rt.NewSignal(1)
			lowSig := rt.NewSignal(0)

			var lowEffectLog []int
			// lowEffect has height 1 (< height 4 of writerComputed!)
			rt.NewEffect(func() {
				lowEffectLog = append(lowEffectLog, lowSig.Read())
			})

			c1 := rt.NewComputed(func() int { return root.Read() + 1 })
			c2 := rt.NewComputed(func() int { return c1.Read() + 1 })
			c3 := rt.NewComputed(func() int {
				v := c2.Read()
				// Writing lowSig (height-1 subscriber) while draining height-3 node!
				lowSig.Write(v * 10)
				return v * 2
			})

			// Also register an OnSettled before trigger to ensure RunSuspended prevents leaking into c3!
			settledRan := 0
			otherSig := rt.NewSignal(100)
			rt.OnSettled(func() {
				_ = otherSig.Read()
				settledRan++
			})

			assert.Equal(t, 6, c3.Read())
			assert.Equal(t, []int{0, 30}, lowEffectLog)

			root.Write(5)
			assert.Equal(t, 14, c3.Read())
			assert.Equal(t, []int{0, 30, 70}, lowEffectLog)
			assert.Equal(t, 1, settledRan)

			// Verify otherSig read inside OnSettled did NOT leak into c3's dependencies!
			c3Deps := 0
			for range c3.computed.Deps() {
				c3Deps++
			}
			assert.Equal(t, 1, c3Deps)
		})
	})

	t.Run("Owner.Run reentrantly calling Dispose Cleanup and nested Run does not deadlock", func(t *testing.T) {
		runWithTimeout(t, 2*time.Second, "Owner.Run reentrant Dispose/Cleanup/Run", func() {
			rt := NewRuntime()
			defer rt.Dispose()

			o := rt.NewOwner()
			cleaned := 0

			err := o.Run(func() error {
				rt.OnCleanup(func() { cleaned++ })
				// Nested Run on same Owner
				_ = o.Run(func() error {
					rt.OnCleanup(func() { cleaned++ })
					return nil
				})
				// Reentrant Dispose on same Owner from inside Run
				o.Dispose()
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, 2, cleaned)
		})
	})

	t.Run("reentrantMutex blocks cleanly under GOMAXPROCS=1 without livelock", func(t *testing.T) {
		if runtime.GOARCH == "wasm" {
			t.Skip("skipping GOMAXPROCS manipulation on wasm")
		}
		prev := runtime.GOMAXPROCS(1)
		defer runtime.GOMAXPROCS(prev)

		runWithTimeout(t, 3*time.Second, "GOMAXPROCS=1 reentrantMutex contention", func() {
			rt := NewRuntime()
			defer rt.Dispose()

			o := rt.NewOwner()
			var wg sync.WaitGroup
			var total atomic.Int32

			for range 8 {
				wg.Go(func() {
					for range 50 {
						_ = o.Run(func() error {
							runtime.Gosched()
							total.Add(1)
							return nil
						})
					}
				})
			}
			wg.Wait()
			assert.Equal(t, int32(400), total.Load())
		})
	})
}

// 3. Regression for per-goroutine memory leak & peak map bucket release.
func TestRegression_ShortLivedGoroutineZeroLeak(t *testing.T) {
	if runtime.GOARCH == "wasm" {
		t.Skip("skipping 5000-goroutine stress test on wasm")
	}

	rt := NewRuntime()
	defer rt.Dispose()

	shared := rt.NewSignal(0)

	// Phase 1: Simultaneous >80 goroutine burst to trigger peak > 64 map shrink-to-nil on idle.
	const burst = 96
	ready := make(chan struct{})
	var release sync.WaitGroup
	release.Add(1)
	var burstWG sync.WaitGroup
	var entered atomic.Int32

	for range burst {
		burstWG.Go(func() {
			_ = rt.NewOwner().Run(func() error {
				if entered.Add(1) == burst {
					close(ready)
				}
				release.Wait()
				return nil
			})
		})
	}
	<-ready
	activeDuringBurst, lenDuringBurst := rt.rt.ActiveScopeStats()
	assert.Equal(t, int32(burst), activeDuringBurst)
	assert.Equal(t, burst, lenDuringBurst)
	release.Done()
	burstWG.Wait()

	activeAfterBurst, lenAfterBurst := rt.rt.ActiveScopeStats()
	assert.Equal(t, int32(0), activeAfterBurst)
	assert.Equal(t, 0, lenAfterBurst)
	assert.True(t, rt.rt.ScopesIsNil(), "scope map backing buckets should be released after >64 burst drains to 0")

	// Phase 2: 5,000 short-lived goroutines across Batch, Effect, Owner.Run, Untrack, and Panics.
	var wg sync.WaitGroup
	for i := range 5000 {
		wg.Go(func() {
			switch i % 5 {
			case 0:
				rt.NewBatch(func() {
					shared.Write(i)
				})
			case 1:
				o := rt.NewOwner()
				_ = o.Run(func() error {
					rt.NewEffect(func() { _ = shared.Read() })
					return nil
				})
				o.Dispose()
			case 2:
				_ = rt.Untrack(func() int { return shared.Read() })
			case 3:
				// Caught panic inside Owner.Run
				o := rt.NewOwner()
				o.OnError(func(any) {})
				_ = o.Run(func() error {
					panic("caught short-lived panic")
				})
				o.Dispose()
			case 4:
				// Uncaught panic recovered externally
				func() {
					defer func() { _ = recover() }()
					rt.NewBatch(func() {
						panic("uncaught batch panic")
					})
				}()
			}
		})
	}
	wg.Wait()

	active, mapLen := rt.rt.ActiveScopeStats()
	assert.Equal(t, int32(0), active, "activeScopes must return to 0")
	assert.Equal(t, 0, mapLen, "goroutineScope table must be completely empty")
}

// 4. Regression for Queue slice-aliasing overwrite, Flush panic safety, and Computed.OnDispose FlagInHeap leak.
func TestRegression_QueueAliasingPanicSafetyAndHeapCleanup(t *testing.T) {
	t.Run("OnSettled re-enqueuing multiple callbacks does not overwrite sibling callbacks", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(0)
		rt.NewEffect(func() { _ = s.Read() })

		var order []string
		// Queue cb1 and cb2 BEFORE flush.
		// In v0.1.0, cb1 appending cb3 & cb4 after q.callbacks[:0] overwrote cb2 in the backing array!
		rt.OnSettled(func() {
			order = append(order, "cb1")
			rt.OnSettled(func() { order = append(order, "cb3") })
			rt.OnSettled(func() { order = append(order, "cb4") })
		})
		rt.OnSettled(func() {
			order = append(order, "cb2")
		})

		s.Write(1)
		assert.Equal(t, []string{"cb1", "cb2"}, order)

		// Next flush runs cb3 and cb4 cleanly.
		s.Write(2)
		assert.Equal(t, []string{"cb1", "cb2", "cb3", "cb4"}, order)
	})

	t.Run("unhandled panic in Effect or OnSettled does not cause fatal unlock of unlocked mutex", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		bad := rt.NewSignal(0)
		good := rt.NewSignal(0)
		var goodSeen []int

		o := rt.NewOwner()
		_ = o.Run(func() error {
			rt.NewEffect(func() {
				if bad.Read() > 0 {
					panic("unhandled effect panic")
				}
			})
			return nil
		})
		rt.NewEffect(func() {
			goodSeen = append(goodSeen, good.Read())
		})

		assert.PanicsWithValue(t, "unhandled effect panic", func() {
			bad.Write(1)
		})
		o.Dispose()

		// Runtime mutex and flushing state must still be healthy after unhandled panic!
		good.Write(42)
		assert.Equal(t, []int{0, 42}, goodSeen)
	})

	t.Run("disposing a dirty Computed in heap removes it cleanly (AddFlag vs SetFlags)", func(t *testing.T) {
		var scheduledFlush func()
		rt := NewRuntime(RuntimeOptions{
			SingleThreaded: true,
			OnSchedule:     func(flush func()) { scheduledFlush = flush },
		})
		defer rt.Dispose()

		s := rt.NewSignal(1)
		compRuns := 0
		o := rt.NewOwner()
		_ = o.Run(func() error {
			_ = rt.NewComputed(func() int {
				compRuns++
				return s.Read() * 2
			})
			return nil
		})
		assert.Equal(t, 1, compRuns)

		// Dirty the computed so it sits inside PriorityHeap with FlagInHeap.
		s.Write(2)
		assert.Equal(t, 1, rt.rt.HeapLen())

		// Disposing o must remove the Computed from PriorityHeap despite setting FlagDisposed!
		o.Dispose()
		assert.Equal(t, 0, rt.rt.HeapLen())

		if scheduledFlush != nil {
			scheduledFlush()
		}
		assert.Equal(t, 1, compRuns, "disposed computed must never recompute")
	})

	t.Run("empty NewBatch does not fire OnSettled or prematurely flush another goroutine batch", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		settled := 0
		rt.OnSettled(func() { settled++ })

		rt.NewBatch(func() {})
		assert.Equal(t, 0, settled, "empty NewBatch must not flush")

		if runtime.GOARCH != "wasm" {
			s := rt.NewSignal(0)
			effectRuns := atomic.Int32{}
			rt.NewEffect(func() {
				_ = s.Read()
				effectRuns.Add(1)
			})
			assert.Equal(t, int32(1), effectRuns.Load())

			g1Written := make(chan struct{})
			g2EmptyBatchDone := make(chan struct{})
			g1Done := make(chan struct{})

			go func() {
				defer close(g1Done)
				rt.NewBatch(func() {
					s.Write(1)
					close(g1Written)
					<-g2EmptyBatchDone
					s.Write(2)
				})
			}()

			<-g1Written
			// G2 runs an empty batch while G1's batch is mid-flight
			rt.NewBatch(func() {})
			assert.Equal(t, int32(1), effectRuns.Load(), "G2 empty batch must not flush G1 unfinished batch")
			close(g2EmptyBatchDone)
			<-g1Done
			assert.Equal(t, int32(2), effectRuns.Load(), "G1 batch flushes once at exit")
		}
	})
}

// 5. Regression for Push-Pull consistency in NewBatch, Untrack blindness, Cleanup leak, and Cycle detection.
func TestRegression_PushPullUntrackAndCycles(t *testing.T) {
	t.Run("multi-hop chain and unchanged-intermediate pruning inside NewBatch", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(1)
		c1Runs, c2Runs, c3Runs := 0, 0, 0
		c1 := rt.NewComputed(func() int {
			c1Runs++
			return s.Read() * 2
		})
		c2 := rt.NewComputed(func() int {
			c2Runs++
			return c1.Read() + 10
		})
		c3 := rt.NewComputed(func() int {
			c3Runs++
			return c2.Read() * 3
		})

		// Constant intermediate branch: s -> zero -> afterZero
		zeroRuns, afterZeroRuns := 0, 0
		zero := rt.NewComputed(func() int {
			zeroRuns++
			return s.Read() * 0
		})
		afterZero := rt.NewComputed(func() int {
			afterZeroRuns++
			return zero.Read() + 99
		})

		rt.NewBatch(func() {
			s.Write(5)
			// Multi-hop pull inside NewBatch must immediately observe fresh derived value (5*2 + 10)*3 = 60!
			assert.Equal(t, 60, c3.Read())
			// Unchanged intermediate zero must NOT cause afterZero to recompute!
			assert.Equal(t, 99, afterZero.Read())
		})

		// Batch exit must NOT double-recompute already-pulled nodes!
		assert.Equal(t, 2, c1Runs)
		assert.Equal(t, 2, c2Runs)
		assert.Equal(t, 2, c3Runs)
		assert.Equal(t, 2, zeroRuns)
		assert.Equal(t, 1, afterZeroRuns, "afterZero must not recompute when zero output did not change")
	})

	t.Run("pulling Computed inside NewBatch still triggers downstream Effect once on batch exit", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(1)
		double := rt.NewComputed(func() int { return s.Read() * 2 })

		var effectLog []int
		rt.NewEffect(func() {
			effectLog = append(effectLog, double.Read())
		})
		assert.Equal(t, []int{2}, effectLog)

		rt.NewBatch(func() {
			s.Write(10)
			assert.Equal(t, 20, double.Read())
			// Effect must not have run mid-batch yet
			assert.Equal(t, []int{2}, effectLog)
		})

		// Effect MUST still run once when batch finishes!
		assert.Equal(t, []int{2, 20}, effectLog)
	})

	t.Run("batch write -> pull -> rollback write has zero diamond glitch", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(0)
		c1 := rt.NewComputed(func() int { return s.Read() * 10 })
		c2 := rt.NewComputed(func() int { return s.Read() + c1.Read() })

		rt.NewBatch(func() {
			s.Write(1)
			assert.Equal(t, 10, c1.Read()) // pulls c1=10, marks c2 dirty
			s.Write(0)                     // rolls s back to 0, re-dirties c1
			// Reading c2 must re-pull c1=0 first rather than using stale c1=10!
			assert.Equal(t, 0, c2.Read())
		})
		assert.Equal(t, 0, c2.Read())
	})

	t.Run("pulling dirty Computed or creating NewEffect inside Untrack does not lose dependencies", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(1)
		c := rt.NewComputed(func() int { return s.Read() * 2 })

		// Dirty c inside batch, then pull c inside Untrack!
		rt.NewBatch(func() {
			s.Write(5)
			val := rt.Untrack(func() int { return c.Read() })
			assert.Equal(t, 10, val)
		})

		// Subsequent update to s must STILL update c!
		s.Write(7)
		assert.Equal(t, 14, c.Read())

		// Creating NewEffect inside Untrack must STILL track its own body!
		var effectLog []int
		rt.Untrack(func() int {
			rt.NewEffect(func() {
				effectLog = append(effectLog, s.Read())
			})
			return 0
		})
		s.Write(9)
		assert.Equal(t, []int{7, 9}, effectLog)
	})

	t.Run("reads inside OnCleanup do not leak as dependencies of subsequent runs", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		trigger := rt.NewSignal(1)
		secret := rt.NewSignal(100)
		runs := 0

		rt.NewEffect(func() {
			runs++
			_ = trigger.Read()
			rt.OnCleanup(func() {
				// Reading secret during cleanup must NOT subscribe the effect to secret!
				_ = secret.Read()
			})
		})
		assert.Equal(t, 1, runs)

		trigger.Write(2) // runs cleanup (which reads secret), then re-runs effect
		assert.Equal(t, 2, runs)

		secret.Write(200) // must NOT trigger effect!
		assert.Equal(t, 2, runs)
	})

	t.Run("same-goroutine cycle panics into OnError while concurrent reads do not false-positive", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		o := rt.NewOwner()
		var caught any
		o.OnError(func(err any) { caught = err })

		toggle := rt.NewSignal(false)
		var a, b *Computed[int]
		_ = o.Run(func() error {
			a = rt.NewComputed(func() int {
				if toggle.Read() {
					return b.Read() + 1
				}
				return 1
			})
			b = rt.NewComputed(func() int {
				return a.Read() + 1
			})
			return nil
		})
		assert.Nil(t, caught)
		assert.Equal(t, 2, b.Read())

		// Introduce cycle a <-> b
		toggle.Write(true)
		assert.NotNil(t, caught)
		assert.Contains(t, fmt.Sprint(caught), "cyclic dependency")

		if runtime.GOARCH != "wasm" {
			// Concurrent pull reads on a slow Computed must serialize without false cycle panic!
			slowSig := rt.NewSignal(1)
			compRuns := atomic.Int32{}
			slowComp := rt.NewComputed(func() int {
				compRuns.Add(1)
				v := slowSig.Read()
				time.Sleep(5 * time.Millisecond)
				return v * 10
			})

			var wg sync.WaitGroup
			rt.NewBatch(func() {
				slowSig.Write(3)
				for range 8 {
					wg.Go(func() {
						assert.Equal(t, 30, slowComp.Read())
					})
				}
				wg.Wait()
			})
			assert.Equal(t, int32(2), compRuns.Load(), "slowComputed should only recompute once for slowSig=3")
		}
	})
}

// 6. Regression for >2000 deep chain, diamond DAG longest-path height relaxation, and dependency dedup.
func TestRegression_GraphTopologyAndDedup(t *testing.T) {
	t.Run("chain deeper than 2500 nodes does not panic on fixed 2000-bucket overflow", func(t *testing.T) {
		rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
		defer rt.Dispose()

		const depth = 2500
		root := rt.NewSignal(1)
		cur := rt.NewComputed(func() int { return root.Read() + 1 })
		for range depth - 1 {
			prev := cur
			cur = rt.NewComputed(func() int { return prev.Read() + 1 })
		}

		assert.Equal(t, depth+1, cur.Read())
		root.Write(10)
		assert.Equal(t, depth+10, cur.Read())
	})

	t.Run("diamond DAG dynamic height relaxation prevents topological inversion glitch", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		// Build dynamic height elevator: s -> e1 -> e2 -> e3 -> e4 -> e5 (height 5)
		s := rt.NewSignal(1)
		elevate := rt.NewSignal(false)
		e1 := rt.NewComputed(func() int { return s.Read() })
		e2 := rt.NewComputed(func() int { return e1.Read() })
		e3 := rt.NewComputed(func() int { return e2.Read() })
		e4 := rt.NewComputed(func() int { return e3.Read() })
		e5 := rt.NewComputed(func() int { return e4.Read() })

		// A initially has height 1; when elevate=true, A depends on e5 so A rises to height 6!
		a := rt.NewComputed(func() int {
			if elevate.Read() {
				return e5.Read()
			}
			return s.Read()
		})
		// Asymmetric diamond from A to D:
		// Short edge: A -> D
		// Long path:  A -> B -> C -> D
		b := rt.NewComputed(func() int { return a.Read() * 2 })
		c := rt.NewComputed(func() int { return b.Read() + 1 })
		dRuns := 0
		var observedGlitch bool
		d := rt.NewComputed(func() int {
			dRuns++
			av := a.Read()
			cv := c.Read()
			if cv != av*2+1 {
				observedGlitch = true
			}
			return av + cv
		})

		var effectLog []int
		rt.NewEffect(func() {
			effectLog = append(effectLog, d.Read())
		})

		// Elevate A's height from 1 to 6: 2-pass Kahn must relax B=7, C=8, D=9 (NOT D=7 < C=8!)
		elevate.Write(true)
		assert.Less(t, c.computed.GetHeight(), d.computed.GetHeight(), "D height must strictly exceed C height")

		dRuns = 0
		s.Write(10)
		assert.False(t, observedGlitch, "D must never observe inconsistent (A, C) values")
		assert.Equal(t, 1, dRuns, "D must recompute exactly once on s.Write(10)")
		assert.Equal(t, []int{4, 31}, effectLog)
	})

	t.Run("non-consecutive duplicate reads (a, b, a) and >16 signals do not create duplicate links", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		a := rt.NewSignal(1)
		b := rt.NewSignal(2)
		comp := rt.NewComputed(func() int {
			// Non-consecutive duplicate reads of a and b
			return a.Read() + b.Read() + a.Read() + b.Read() + a.Read()
		})
		assert.Equal(t, 7, comp.Read())

		depCount := 0
		for range comp.computed.Deps() {
			depCount++
		}
		assert.Equal(t, 2, depCount, "a, b, a, b, a must only create 2 dependency links")

		aSubs := 0
		for range a.signal.Subs() {
			aSubs++
		}
		assert.Equal(t, 1, aSubs, "Signal a must only hold 1 subscriber link")

		// Also verify >16 dependencies crossing inlineDepDedupLimit backfill threshold!
		const many = 24
		sigs := make([]*Signal[int], many)
		for i := range many {
			sigs[i] = rt.NewSignal(i)
		}
		bigComp := rt.NewComputed(func() int {
			sum := 0
			// Read all 24 twice in interleaved order
			for i := range many {
				sum += sigs[i].Read()
			}
			for i := many - 1; i >= 0; i-- {
				sum += sigs[i].Read()
			}
			return sum
		})
		_ = bigComp.Read()

		bigDepCount := 0
		for range bigComp.computed.Deps() {
			bigDepCount++
		}
		assert.Equal(t, many, bigDepCount, "reading 24 signals twice must create exactly 24 links")
	})
}

// 7. Regression for struct-with-interface comparability panic & Computed custom Predicate semantics.
func TestRegression_PredicatesAndInterfaceComparability(t *testing.T) {
	t.Run("struct and array containing interface with uncomparable slice payload do not panic", func(t *testing.T) {
		type Box struct {
			Label string
			Data  any
		}

		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(Box{Label: "init", Data: []int{1, 2}})
		updates := 0
		c := rt.NewComputed(func() [2]any {
			updates++
			b := s.Read()
			return [2]any{b.Label, b.Data}
		})

		assert.NotPanics(t, func() {
			// Equal slice payload -> DeepEqual suppresses propagation without panicking on `==`!
			s.Write(Box{Label: "init", Data: []int{1, 2}})
		})
		assert.Equal(t, 1, updates)

		assert.NotPanics(t, func() {
			s.Write(Box{Label: "next", Data: []int{1, 2, 3}})
		})
		assert.Equal(t, 2, updates)
		assert.Equal(t, "next", c.Read()[0])
	})

	t.Run("NewComputed custom Predicate argument order, no initial call, and old-value preservation", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		var comparisons []string
		src := rt.NewSignal(1)

		// Also verify initial panic caught by OnError does NOT cause next run to pass nil/zero to Predicate!
		failFirst := true
		o := rt.NewOwner()
		o.OnError(func(any) {})

		var comp *Computed[int]
		_ = o.Run(func() error {
			comp = rt.NewComputed(func() int {
				v := src.Read()
				if failFirst {
					panic("initial failure")
				}
				return v
			}, SignalOptions[int]{
				Predicate: func(prev, next int) bool {
					comparisons = append(comparisons, fmt.Sprintf("%d->%d", prev, next))
					// Suppress even numbers (treat as unchanged)
					return next%2 == 0
				},
			})
			return nil
		})

		assert.Empty(t, comparisons, "Predicate must not run when initial compute panicked")

		// First successful compute after panic: still must NOT call Predicate against zero value!
		failFirst = false
		src.Write(3)
		assert.Empty(t, comparisons, "Predicate must not run on first successful value initialization")
		assert.Equal(t, 3, comp.Read())

		var downstream []int
		rt.NewEffect(func() {
			downstream = append(downstream, comp.Read())
		})

		// Write 4 (even -> Predicate returns true -> suppressed, value MUST stay 3!)
		src.Write(4)
		assert.Equal(t, []string{"3->4"}, comparisons)
		assert.Equal(t, 3, comp.Read(), "suppressed update must NOT overwrite Computed old value")
		assert.Equal(t, []int{3}, downstream)

		// Write 5 (odd -> Predicate compares preserved 3 -> 5, NOT 4 -> 5!)
		src.Write(5)
		assert.Equal(t, []string{"3->4", "3->5"}, comparisons)
		assert.Equal(t, 5, comp.Read())
		assert.Equal(t, []int{3, 5}, downstream)
	})
}

// 8. Explicit *sig.Runtime, SingleThreaded, OnSchedule Godot frame loop simulation, Context.ValueIn, and Dispose.
func TestRegression_ExplicitRuntimeAndOnSchedule(t *testing.T) {
	t.Run("SingleThreaded + OnSchedule coalesces writes, respects NewBatch, and runs full settled phase order", func(t *testing.T) {
		var pendingFlushes []func()
		scheduleCount := 0

		rt := NewRuntime(RuntimeOptions{
			SingleThreaded: true,
			OnSchedule: func(flush func()) {
				scheduleCount++
				pendingFlushes = append(pendingFlushes, flush)
			},
		})
		defer rt.Dispose()

		s := rt.NewSignal(0)
		c := rt.NewComputed(func() int { return s.Read() * 10 })
		var timeline []string

		rt.NewEffect(func() {
			timeline = append(timeline, fmt.Sprintf("user:%d", c.Read()))
		})
		rt.NewRenderEffect(func() {
			timeline = append(timeline, fmt.Sprintf("render:%d", c.Read()))
		})
		timeline = nil // clear initial creation logs

		// Inside NewBatch, OnSchedule must NOT fire until outermost batch completes!
		rt.NewBatch(func() {
			s.Write(1)
			s.Write(2)
			assert.Equal(t, 0, scheduleCount, "OnSchedule must not fire mid-batch")
		})
		assert.Equal(t, 1, scheduleCount, "OnSchedule must fire once on batch completion")

		// Multiple extra writes in the same frame must coalesce without re-invoking OnSchedule!
		s.Write(3)
		s.Write(4)
		assert.Equal(t, 1, scheduleCount, "multiple writes in one frame must coalesce into 1 OnSchedule call")
		assert.Empty(t, timeline, "effects must wait until Godot Process() calls flush")

		// Register all three settled hooks + re-schedule from OnSettled!
		rt.OnRenderSettled(func() { timeline = append(timeline, "renderSettled") })
		rt.OnUserSettled(func() { timeline = append(timeline, "userSettled") })
		rt.OnSettled(func() {
			timeline = append(timeline, "settled")
			s.Write(5) // must trigger a new OnSchedule for next frame without losing wakeup!
		})

		// Simulate Frame 1 Process()
		flush1 := pendingFlushes[0]
		pendingFlushes = pendingFlushes[1:]
		flush1()

		assert.Equal(t, []string{
			"render:40",
			"renderSettled",
			"user:40",
			"userSettled",
			"settled",
		}, timeline)
		assert.Equal(t, 2, scheduleCount, "Write inside OnSettled must schedule Frame 2")
		require.Len(t, pendingFlushes, 1)

		// Simulate Frame 2 Process()
		timeline = nil
		pendingFlushes[0]()
		assert.Equal(t, []string{"render:50", "user:50"}, timeline)
	})

	t.Run("SingleThreaded:false + OnSchedule dispatches background goroutine writes onto main thread safely", func(t *testing.T) {
		if runtime.GOARCH == "wasm" {
			t.Skip("skipping multi-goroutine main-thread dispatch test on wasm")
		}

		flushCh := make(chan func(), 16)
		rt := NewRuntime(RuntimeOptions{
			SingleThreaded: false,
			OnSchedule: func(flush func()) {
				flushCh <- flush
			},
		})
		defer rt.Dispose()

		a := rt.NewSignal(0)
		b := rt.NewSignal(0)
		effectObservedSum := 0

		// Effects only ever touch effectObservedSum on the simulated "main thread" below!
		rt.NewRenderEffect(func() {
			effectObservedSum = a.Read() + b.Read()
		})

		var workers sync.WaitGroup
		workers.Go(func() {
			for i := 1; i <= 100; i++ {
				a.Write(i)
			}
		})
		workers.Go(func() {
			for i := 1; i <= 100; i++ {
				b.Write(i * 10)
			}
		})

		workersDone := make(chan struct{})
		go func() {
			workers.Wait()
			close(workersDone)
		}()

		// Simulated Godot main thread loop draining flushCh
	loop:
		for {
			select {
			case flush := <-flushCh:
				flush()
			case <-workersDone:
				for {
					select {
					case flush := <-flushCh:
						flush()
					default:
						rt.Flush()
						break loop
					}
				}
			}
		}

		assert.Equal(t, 1100, effectObservedSum)
	})

	t.Run("package-level Context ValueIn/SetIn isolation, long-session rootOwner GC, and post-Dispose no-op", func(t *testing.T) {
		var pkgTheme = NewContext("default-theme")

		var delayedFlush func()
		rt1 := NewRuntime(RuntimeOptions{
			SingleThreaded: true,
			OnSchedule:     func(flush func()) { delayedFlush = flush },
		})
		rt2 := NewRuntime(RuntimeOptions{SingleThreaded: true})

		// Long-session top-level Owner create & dispose must detach from rt1.rootOwner (0 leak!)
		for range 50 {
			dlg := rt1.NewOwner()
			_ = dlg.Run(func() error {
				pkgTheme.SetIn(rt1, "dark")
				assert.Equal(t, "dark", pkgTheme.ValueIn(rt1))
				assert.Equal(t, "default-theme", pkgTheme.ValueIn(rt2))
				return nil
			})
			dlg.Dispose()
		}
		assert.Equal(t, 0, rt1.rt.RootChildrenCount(), "disposed top-level owners must detach from rootOwner")

		// Remaining live effect cleaned up on rt1.Dispose(), and delayed OnSchedule flush becomes no-op
		s := rt1.NewSignal(1)
		cleaned := false
		effectRuns := 0
		o := rt1.NewOwner()
		_ = o.Run(func() error {
			rt1.NewEffect(func() {
				effectRuns++
				_ = s.Read()
				rt1.OnCleanup(func() { cleaned = true })
			})
			return nil
		})
		assert.Equal(t, 1, effectRuns)

		s.Write(2) // schedules delayedFlush
		require.NotNil(t, delayedFlush)

		rt1.Dispose()
		assert.True(t, cleaned, "Runtime.Dispose must cascade cleanups on live subtrees")

		// Delayed flush arriving after Runtime.Dispose must be a safe no-op!
		delayedFlush()
		s.Write(3)
		rt1.Flush()
		assert.Equal(t, 1, effectRuns)
		rt2.Dispose()
	})
}

// 9. Benchmarks verifying 0-reflection hot path and SingleThreaded lock-free throughput.
func BenchmarkSignalWriteComparable(b *testing.B) {
	rt := NewRuntime()
	defer rt.Dispose()

	s := rt.NewSignal(0)
	c := rt.NewComputed(func() int { return s.Read() * 2 })

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		s.Write(i & 127)
		_ = c.Read()
	}
}

func BenchmarkSingleThreadedSignalWrite(b *testing.B) {
	rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
	defer rt.Dispose()

	s := rt.NewSignal(0)
	c := rt.NewComputed(func() int { return s.Read() * 2 })

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		s.Write(i & 127)
		_ = c.Read()
	}
}
