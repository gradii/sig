package sig

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/AnatoleLucet/sig/internal"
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
						c := rt.NewComputed(func() int { return sig.Read() + j })
						_ = c.Read()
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

			count.Write(10)
			assert.Equal(t, 20, double.Read())
			assert.GreaterOrEqual(t, nestedRuns, 2)
			assert.GreaterOrEqual(t, nestedCleanups, 1)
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

// 2. Regression for deadlocks, pure Computed write guardrail, low-height bucket write, and GOMAXPROCS=1 reentrantMutex.
func TestRegression_DeadlocksGuardrailsAndReentrancy(t *testing.T) {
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
					settledObserved = seen[len(seen)-1]
				}
			})

			s.Write(1)
			assert.Equal(t, []int{0, 1, 2}, seen)
			assert.Equal(t, 2, settledObserved)
		})
	})

	t.Run("NewComputed forbids Signal.Write while high-height Effect writing low-height Signal never strands buckets", func(t *testing.T) {
		runWithTimeout(t, 2*time.Second, "pure Computed guardrail & low-height bucket write", func() {
			rt := NewRuntime()
			defer rt.Dispose()

			src := rt.NewSignal(1)
			illegal := rt.NewComputed(func() int {
				src.Write(2)
				return 0
			})
			assert.Panics(t, func() {
				_ = illegal.Read()
			})

			// High-height RenderEffect (height 4) writing to lowSig (height 1 subscriber) during Flush:
			root := rt.NewSignal(1)
			lowSig := rt.NewSignal(0)

			var lowEffectLog []int
			rt.NewEffect(func() {
				lowEffectLog = append(lowEffectLog, lowSig.Read())
			})

			c1 := rt.NewComputed(func() int { return root.Read() + 1 })
			c2 := rt.NewComputed(func() int { return c1.Read() + 1 })
			c3 := rt.NewComputed(func() int { return c2.Read() * 2 })

			rt.NewRenderEffect(func() {
				lowSig.Write(c3.Read() * 10)
			})

			settledRan := 0
			otherSig := rt.NewSignal(100)
			rt.OnSettled(func() {
				_ = otherSig.Read()
				settledRan++
			})

			assert.Equal(t, []int{0, 60}, lowEffectLog)

			root.Write(5)
			assert.Equal(t, 14, c3.Read())
			assert.Equal(t, []int{0, 60, 140}, lowEffectLog)
			assert.Equal(t, 1, settledRan)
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
				_ = o.Run(func() error {
					rt.OnCleanup(func() { cleaned++ })
					return nil
				})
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
				o := rt.NewOwner()
				o.OnError(func(any) {})
				_ = o.Run(func() error {
					panic("caught short-lived panic")
				})
				o.Dispose()
			case 4:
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

// 4. Regression for Queue slice-aliasing overwrite, Flush panic safety, and heap disposal cleanup.
func TestRegression_QueueAliasingPanicSafetyAndHeapCleanup(t *testing.T) {
	t.Run("OnSettled re-enqueuing multiple callbacks does not overwrite sibling callbacks", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(0)
		rt.NewEffect(func() { _ = s.Read() })

		var order []string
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

		good.Write(42)
		assert.Equal(t, []int{0, 42}, goodSeen)
	})

	t.Run("disposing a dirty Effect in heap removes it cleanly and downgrades live Computed", func(t *testing.T) {
		var scheduledFlush func()
		rt := NewRuntime(RuntimeOptions{
			SingleThreaded: true,
			OnSchedule:     func(flush func()) { scheduledFlush = flush },
		})
		defer rt.Dispose()

		s := rt.NewSignal(1)
		compRuns := 0
		c := rt.NewComputed(func() int {
			compRuns++
			return s.Read() * 2
		})

		effectRuns := 0
		o := rt.NewOwner()
		_ = o.Run(func() error {
			rt.NewEffect(func() {
				effectRuns++
				_ = c.Read()
			})
			return nil
		})
		assert.Equal(t, 1, compRuns)
		assert.Equal(t, 1, effectRuns)

		s.Write(2)
		assert.Equal(t, 1, rt.rt.HeapLen())

		// Disposing o removes the Effect from PriorityHeap AND downgrades c back to Non-Live!
		o.Dispose()
		assert.Equal(t, 0, rt.rt.HeapLen())

		liveSubsOnS := 0
		for range s.node.LiveSubs() {
			liveSubsOnS++
		}
		assert.Equal(t, 0, liveSubsOnS, "s must have 0 live subscribers after Effect disposal downgrades Computed")

		if scheduledFlush != nil {
			scheduledFlush()
		}
		assert.Equal(t, 1, effectRuns, "disposed effect must never run")
		assert.Equal(t, 1, compRuns, "downgraded lazy computed must not eagerly recompute until read")
		assert.Equal(t, 4, c.Read())
		assert.Equal(t, 2, compRuns)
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

		zeroRuns, afterZeroRuns := 0, 0
		zero := rt.NewComputed(func() int {
			zeroRuns++
			return s.Read() * 0
		})
		afterZero := rt.NewComputed(func() int {
			afterZeroRuns++
			return zero.Read() + 99
		})

		// Initial pull
		assert.Equal(t, 36, c3.Read())
		assert.Equal(t, 99, afterZero.Read())

		rt.NewBatch(func() {
			s.Write(5)
			assert.Equal(t, 60, c3.Read())
			assert.Equal(t, 99, afterZero.Read())
		})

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
			assert.Equal(t, []int{2}, effectLog)
		})

		assert.Equal(t, []int{2, 20}, effectLog)
	})

	t.Run("batch write -> pull -> rollback write has zero diamond glitch", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(0)
		c1 := rt.NewComputed(func() int { return s.Read() * 10 })
		c2 := rt.NewComputed(func() int { return s.Read() + c1.Read() })
		assert.Equal(t, 0, c2.Read())

		rt.NewBatch(func() {
			s.Write(1)
			assert.Equal(t, 10, c1.Read())
			s.Write(0)
			assert.Equal(t, 0, c2.Read())
		})
		assert.Equal(t, 0, c2.Read())
	})

	t.Run("pulling dirty Computed or creating NewEffect inside Untrack does not lose dependencies", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(1)
		c := rt.NewComputed(func() int { return s.Read() * 2 })
		assert.Equal(t, 2, c.Read())

		rt.NewBatch(func() {
			s.Write(5)
			val := rt.Untrack(func() int { return c.Read() })
			assert.Equal(t, 10, val)
		})

		s.Write(7)
		assert.Equal(t, 14, c.Read())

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
				_ = secret.Read()
			})
		})
		assert.Equal(t, 1, runs)

		trigger.Write(2)
		assert.Equal(t, 2, runs)

		secret.Write(200)
		assert.Equal(t, 2, runs)
	})

	t.Run("same-goroutine cycle panics into Effect OnError while concurrent reads do not false-positive", func(t *testing.T) {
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
			rt.NewEffect(func() {
				_ = b.Read()
			})
			return nil
		})
		assert.Nil(t, caught)
		assert.Equal(t, 2, b.Read())

		toggle.Write(true)
		assert.NotNil(t, caught)
		assert.Contains(t, fmt.Sprint(caught), "cycle")

		if runtime.GOARCH != "wasm" {
			slowSig := rt.NewSignal(1)
			compRuns := atomic.Int32{}
			slowComp := rt.NewComputed(func() int {
				compRuns.Add(1)
				v := slowSig.Read()
				time.Sleep(5 * time.Millisecond)
				return v * 10
			})
			assert.Equal(t, 10, slowComp.Read())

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
			assert.Equal(t, int32(2), compRuns.Load())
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

		var observed int
		rt.NewEffect(func() {
			observed = cur.Read()
		})
		assert.Equal(t, depth+1, observed)

		root.Write(10)
		assert.Equal(t, depth+10, observed)
	})

	t.Run("diamond DAG dynamic height relaxation prevents topological inversion glitch", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		s := rt.NewSignal(1)
		elevate := rt.NewSignal(false)
		e1 := rt.NewComputed(func() int { return s.Read() })
		e2 := rt.NewComputed(func() int { return e1.Read() })
		e3 := rt.NewComputed(func() int { return e2.Read() })
		e4 := rt.NewComputed(func() int { return e3.Read() })
		e5 := rt.NewComputed(func() int { return e4.Read() })

		a := rt.NewComputed(func() int {
			if elevate.Read() {
				return e5.Read()
			}
			return s.Read()
		})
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

		elevate.Write(true)
		assert.Less(t, c.node.GetHeight(), d.node.GetHeight(), "D height must strictly exceed C height")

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
			return a.Read() + b.Read() + a.Read() + b.Read() + a.Read()
		})
		// Subscribe an Effect so comp is Live and attaches reverse links to a and b.
		rt.NewEffect(func() { _ = comp.Read() })
		assert.Equal(t, 7, comp.Read())

		depCount := 0
		for range comp.node.Deps() {
			depCount++
		}
		assert.Equal(t, 2, depCount, "a, b, a, b, a must only create 2 dependency links")

		aSubs := 0
		for range a.node.LiveSubs() {
			aSubs++
		}
		assert.Equal(t, 1, aSubs, "Signal a must only hold 1 live subscriber link")

		const many = 24
		sigs := make([]*Signal[int], many)
		for i := range many {
			sigs[i] = rt.NewSignal(i)
		}
		bigComp := rt.NewComputed(func() int {
			sum := 0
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
		for range bigComp.node.Deps() {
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
		assert.Equal(t, "init", c.Read()[0])
		assert.Equal(t, 1, updates)

		assert.NotPanics(t, func() {
			s.Write(Box{Label: "init", Data: []int{1, 2}})
		})
		_ = c.Read()
		assert.Equal(t, 1, updates)

		assert.NotPanics(t, func() {
			s.Write(Box{Label: "next", Data: []int{1, 2, 3}})
		})
		assert.Equal(t, "next", c.Read()[0])
		assert.Equal(t, 2, updates)
	})

	t.Run("NewComputed custom Predicate argument order, no initial call, and old-value preservation", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		var comparisons []string
		src := rt.NewSignal(1)
		failFirst := true

		comp := rt.NewComputed(func() int {
			v := src.Read()
			if failFirst {
				panic("initial failure")
			}
			return v
		}, SignalOptions[int]{
			Predicate: func(prev, next int) bool {
				comparisons = append(comparisons, fmt.Sprintf("%d->%d", prev, next))
				return next%2 == 0
			},
		})

		assert.PanicsWithValue(t, "initial failure", func() {
			_ = comp.Read()
		})
		assert.Empty(t, comparisons, "Predicate must not run when initial compute panicked")

		// First successful compute after error recovery: still must NOT call Predicate against zero value!
		failFirst = false
		src.Write(3)
		assert.Equal(t, 3, comp.Read())
		assert.Empty(t, comparisons, "Predicate must not run when recovering from error state")

		var downstream []int
		rt.NewEffect(func() {
			downstream = append(downstream, comp.Read())
		})

		// Write 4 (even -> Predicate returns true -> suppressed, value MUST stay 3!)
		src.Write(4)
		assert.Equal(t, 3, comp.Read(), "suppressed update must NOT overwrite Computed old value")
		assert.Equal(t, []string{"3->4"}, comparisons)
		assert.Equal(t, []int{3}, downstream)

		// Write 5 (odd -> Predicate compares preserved 3 -> 5, NOT 4 -> 5!)
		src.Write(5)
		assert.Equal(t, 5, comp.Read())
		assert.Equal(t, []string{"3->4", "3->5"}, comparisons)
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
		timeline = nil

		rt.NewBatch(func() {
			s.Write(1)
			s.Write(2)
			assert.Equal(t, 0, scheduleCount, "OnSchedule must not fire mid-batch")
		})
		assert.Equal(t, 1, scheduleCount, "OnSchedule must fire once on batch completion")

		s.Write(3)
		s.Write(4)
		assert.Equal(t, 1, scheduleCount, "multiple writes in one frame must coalesce into 1 OnSchedule call")
		assert.Empty(t, timeline, "effects must wait until Godot Process() calls flush")

		rt.OnRenderSettled(func() { timeline = append(timeline, "renderSettled") })
		rt.OnUserSettled(func() { timeline = append(timeline, "userSettled") })
		rt.OnSettled(func() {
			timeline = append(timeline, "settled")
			s.Write(5)
		})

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

		s.Write(2)
		require.NotNil(t, delayedFlush)

		rt1.Dispose()
		assert.True(t, cleaned, "Runtime.Dispose must cascade cleanups on live subtrees")

		delayedFlush()
		s.Write(3)
		rt1.Flush()
		assert.Equal(t, 1, effectRuns)
		rt2.Dispose()
	})
}

// 9. Phase 3 Review Regressions: mid-computation epoch bump dedup (R1), lock-free concurrent
// Computed reads (R2), LinkedSignal concurrent manual-write vs upstream-write race (R3),
// compact struct memory footprint (M1-M5), and concurrent/construction zero-alloc hot paths (A1-A4).
func TestRegression_Phase3ReviewFixesAndMemoryFootprint(t *testing.T) {
	t.Run("R1: mid-computation epoch bump during alternating reads (a, b, a) never leaks duplicate links", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		a := rt.NewSignal(1)
		b := rt.NewSignal(10)
		unrelated := rt.NewSignal(0)

		comp := rt.NewComputed(func() int {
			v1 := a.Read()
			v2 := b.Read()
			// Simulate concurrent goroutine bumping Runtime.epoch mid-computation before re-reading a.
			done := make(chan struct{})
			go func() {
				unrelated.Write(unrelated.Read() + 1)
				close(done)
			}()
			<-done
			v3 := a.Read()
			return v1 + v2 + v3
		})

		var sink int
		rt.NewEffect(func() {
			sink = comp.Read()
		})
		assert.Equal(t, 12, sink)

		for i := 2; i <= 25; i++ {
			a.Write(i)
			assert.Equal(t, i*2+10, sink)

			depCount := 0
			for range comp.node.Deps() {
				depCount++
			}
			assert.Equal(t, 2, depCount, "Computed deps must stay strictly deduplicated at 2")

			liveSubCount := 0
			for range a.node.LiveSubs() {
				liveSubCount++
			}
			assert.Equal(t, 1, liveSubCount, "Signal a must have strictly 1 live subscriber link")
		}
	})

	t.Run("R2: high-concurrency clean Computed.Read works lock-free across Live and Non-Live nodes", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		src := rt.NewSignal(21)
		nonLive := rt.NewComputed(func() int { return src.Read() * 2 })
		live := rt.NewComputed(func() int { return src.Read() * 3 })

		var observed int
		rt.NewEffect(func() {
			observed = live.Read()
		})
		assert.Equal(t, 63, observed)
		assert.Equal(t, 42, nonLive.Read())

		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 2000 {
					if v := nonLive.Read(); v != 42 {
						t.Errorf("unexpected nonLive value: %d", v)
						return
					}
					if v := live.Read(); v != 63 {
						t.Errorf("unexpected live value: %d", v)
						return
					}
				}
			}()
		}
		wg.Wait()
	})

	t.Run("R3: concurrent LinkedSignal.Write and upstream Signal.Write converge without lost dirty state", func(t *testing.T) {
		for _, withEffect := range []bool{false, true} {
			rt := NewRuntime()
			src := rt.NewSignal(0)
			ls := rt.NewLinkedSignal(func() int {
				return src.Read() * 10
			})

			var lastObserved atomic.Int64
			if withEffect {
				rt.NewEffect(func() {
					lastObserved.Store(int64(ls.Read()))
				})
			}

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				for i := 1; i <= 300; i++ {
					src.Write(i)
				}
			}()
			go func() {
				defer wg.Done()
				for i := 1; i <= 300; i++ {
					ls.Write(-i)
				}
			}()
			wg.Wait()

			// A final upstream write after manual writes settle must always win and reset LinkedSignal.
			src.Write(999)
			assert.Equal(t, 9990, ls.Read())
			if withEffect {
				assert.Equal(t, int64(9990), lastObserved.Load())
			}
			rt.Dispose()
		}
	})

	t.Run("M1-M5: compact 64-bit struct sizes do not regress", func(t *testing.T) {
		if unsafe.Sizeof(uintptr(0)) != 8 {
			t.Skip("64-bit struct size assertions only")
		}
		assert.LessOrEqual(t, unsafe.Sizeof(internal.DependencyLink{}), uintptr(48))
		assert.LessOrEqual(t, unsafe.Sizeof(internal.Producer{}), uintptr(88))
		assert.LessOrEqual(t, unsafe.Sizeof(internal.Consumer{}), uintptr(304))
		assert.LessOrEqual(t, unsafe.Sizeof(internal.Owner{}), uintptr(168))
		assert.LessOrEqual(t, unsafe.Sizeof(Signal[int]{}), uintptr(104))
		assert.LessOrEqual(t, unsafe.Sizeof(Computed[int]{}), uintptr(344))
	})

	t.Run("A1-A3: single-alloc construction and 0-alloc steady-state concurrent Signal+Computed update", func(t *testing.T) {
		rt := NewRuntime()
		defer rt.Dispose()

		sigAllocs := testing.AllocsPerRun(200, func() {
			_ = rt.NewSignal(42)
		})
		assert.Equal(t, 1.0, sigAllocs, "NewSignal must allocate strictly 1 heap object")

		statelessCompute := func() int { return 1 }
		compAllocs := testing.AllocsPerRun(200, func() {
			_ = rt.NewComputed(statelessCompute)
		})
		assert.Equal(t, 1.0, compAllocs, "NewComputed must allocate strictly 1 heap object (0 method-value closures)")

		s := rt.NewSignal(0)
		c := rt.NewComputed(func() int { return s.Read() * 2 })
		_ = c.Read()

		step := 1
		steadyAllocs := testing.AllocsPerRun(500, func() {
			step++
			s.Write(step)
			_ = c.Read()
		})
		if runtime.GOARCH != "wasm" {
			// On native targets goid.Get() is 0-alloc assembly; on wasm getGID() uses runtime.Stack.
			assert.Equal(t, 0.0, steadyAllocs, "concurrent Runtime steady-state Write+Computed.Read must be 0 allocs/op")
		}
		assert.Equal(t, step*2, c.Read())
	})
}

// 10. Benchmarks verifying 0-reflection, 0-allocation steady-state hot path.
func BenchmarkSignalWriteComparable(b *testing.B) {
	rt := NewRuntime()
	defer rt.Dispose()

	s := rt.NewSignal(0)
	c := rt.NewComputed(func() int { return s.Read() * 2 })
	_ = c.Read()

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		s.Write(i)
		_ = c.Read()
	}
}

func BenchmarkSingleThreadedSignalWrite(b *testing.B) {
	rt := NewRuntime(RuntimeOptions{SingleThreaded: true})
	defer rt.Dispose()

	s := rt.NewSignal(0)
	c := rt.NewComputed(func() int { return s.Read() * 2 })
	_ = c.Read()

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		s.Write(i)
		_ = c.Read()
	}
}

func BenchmarkConcurrentCleanComputedRead(b *testing.B) {
	rt := NewRuntime()
	defer rt.Dispose()

	s := rt.NewSignal(21)
	c := rt.NewComputed(func() int { return s.Read() * 2 })
	var sink int
	rt.NewEffect(func() {
		sink = c.Read()
	})
	_ = sink

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if c.Read() != 42 {
				b.Fatal("unexpected value")
			}
		}
	})
}
