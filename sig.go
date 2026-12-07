package sig

import (
	"reflect"

	"github.com/AnatoleLucet/sig/internal"
)

func as[T any](v any) T {
	if v == nil {
		var zero T
		return zero
	}
	return v.(T)
}

func buildPredicate[T any](options []SignalOptions[T]) func(a, b any) bool {
	if len(options) > 0 && options[0].Predicate != nil {
		pred := options[0].Predicate
		return func(a, b any) bool {
			return pred(as[T](a), as[T](b))
		}
	}
	if internal.IsStrictlyComparable(reflect.TypeFor[T]()) {
		return internal.ComparablePredicate
	}
	return internal.DefaultPredicate
}

// RuntimeOptions configures an explicit reactive Runtime instance.
type RuntimeOptions struct {
	// SingleThreaded enables a lock-free, GID-free fast path.
	// When true, all reads, writes, batches, owners, and flushes on this Runtime
	// MUST execute on a single goroutine/thread (such as a game engine main thread).
	SingleThreaded bool

	// OnSchedule intercepts flush scheduling with single-cycle coalescing.
	// When non-nil, updates mark the graph dirty and invoke OnSchedule(flush) once
	// per pending cycle instead of flushing synchronously on Write.
	// Cross-goroutine writes dispatched to a main thread MUST keep SingleThreaded: false.
	OnSchedule func(flush func())
}

// Runtime is an isolated reactive dependency graph and scheduler.
// Note: Go 1.27 generic methods on Runtime cannot be used to satisfy interfaces;
// pass *sig.Runtime directly.
type Runtime struct {
	rt *internal.Runtime
}

var defaultPkgRuntime = &Runtime{rt: internal.DefaultRuntime()}

// NewRuntime creates a new isolated reactive Runtime.
func NewRuntime(options ...RuntimeOptions) *Runtime {
	var opts RuntimeOptions
	if len(options) > 0 {
		opts = options[0]
	}
	return &Runtime{
		rt: internal.NewRuntimeWithConfig(internal.RuntimeConfig{
			SingleThreaded: opts.SingleThreaded,
			OnSchedule:     opts.OnSchedule,
		}),
	}
}

// Flush processes all pending computations, effects, and settled callbacks on this Runtime.
func (r *Runtime) Flush() {
	r.rt.Flush()
}

// Dispose tears down all reactive nodes owned by this Runtime and makes subsequent operations no-ops.
func (r *Runtime) Dispose() {
	r.rt.Dispose()
}

// NewSignal creates a read/write signal bound to this Runtime.
func (r *Runtime) NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	return &Signal[T]{
		signal: r.rt.NewSignal(initial, buildPredicate(options)),
	}
}

// NewComputed creates a derived memoized signal bound to this Runtime.
func (r *Runtime) NewComputed[T any](compute func() T, options ...SignalOptions[T]) *Computed[T] {
	return &Computed[T]{
		computed: r.rt.NewComputed(func(c *internal.Computed) any {
			return compute()
		}, buildPredicate(options)),
	}
}

// NewBatch batches multiple signal writes on this Runtime into a single flush cycle.
// On a shared concurrent Runtime, NewBatch coalesces flushes initiated by the calling goroutine;
// use separate *Runtime instances for strict multi-goroutine transaction isolation.
func (r *Runtime) NewBatch(fn func()) {
	r.rt.NewBatch(fn)
}

// NewEffect creates a reactive user effect bound to this Runtime.
// On a synchronous Runtime (OnSchedule == nil), avoid blocking inside an effect via external
// locks or WaitGroups on another goroutine that writes back to the same Runtime.
func (r *Runtime) NewEffect(fn func()) {
	r.rt.NewEffect(internal.EffectUser, fn)
}

// NewRenderEffect creates a reactive render effect bound to this Runtime.
// Render effects run before user effects in each flush wave.
func (r *Runtime) NewRenderEffect(fn func()) {
	r.rt.NewEffect(internal.EffectRender, fn)
}

// Untrack runs fn without tracking reactive dependencies on this Runtime.
func (r *Runtime) Untrack[T any](fn func() T) T {
	var result T
	r.rt.Untrack(func() { result = fn() })
	return result
}

// OnCleanup registers a cleanup function on the current active Owner in this Runtime.
func (r *Runtime) OnCleanup(fn func()) {
	r.rt.OnCleanup(fn)
}

// OnSettled registers a one-shot callback invoked after this Runtime finishes all pending waves.
func (r *Runtime) OnSettled(fn func()) {
	r.rt.OnSettled(fn)
}

// OnUserSettled registers a one-shot callback invoked after the current user-effect wave finishes.
func (r *Runtime) OnUserSettled(fn func()) {
	r.rt.OnUserSettled(fn)
}

// OnRenderSettled registers a one-shot callback invoked after the current render-effect wave finishes.
func (r *Runtime) OnRenderSettled(fn func()) {
	r.rt.OnRenderSettled(fn)
}

// NewContext creates a reactive context bound by default to this Runtime.
func (r *Runtime) NewContext[T any](initial T) *Context[T] {
	return &Context[T]{
		ctx: r.rt.NewContext(initial),
	}
}

// NewOwner creates a reactive lifecycle Owner bound to this Runtime.
func (r *Runtime) NewOwner() *Owner {
	return &Owner{
		owner: r.rt.NewOwner(),
	}
}

type SignalOptions[T any] struct {
	Predicate func(a, b T) bool
}

type Signal[T any] struct {
	signal *internal.Signal
}

// NewSignal creates a read/write signal on the default Runtime.
func NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	return defaultPkgRuntime.NewSignal(initial, options...)
}

// Read returns the current value of the signal, tracking the dependency if within a reactive context.
func (s *Signal[T]) Read() T {
	return as[T](s.signal.Read())
}

// Write updates the signal value and notifies dependents if changed according to its predicate.
func (s *Signal[T]) Write(v T) {
	s.signal.Write(v)
}

type Computed[T any] struct {
	computed *internal.Computed
}

// NewComputed creates a derived memoized signal on the default Runtime.
func NewComputed[T any](compute func() T, options ...SignalOptions[T]) *Computed[T] {
	return defaultPkgRuntime.NewComputed(compute, options...)
}

// Read returns the up-to-date value of the computed signal, pulling pending upstream updates if needed.
func (c *Computed[T]) Read() T {
	return as[T](c.computed.Read())
}

// NewBatch batches multiple signal writes on the default Runtime into a single update cycle.
func NewBatch(fn func()) {
	defaultPkgRuntime.NewBatch(fn)
}

// NewEffect creates a reactive user effect on the default Runtime.
func NewEffect(fn func()) {
	defaultPkgRuntime.NewEffect(fn)
}

// NewRenderEffect creates a reactive render effect on the default Runtime.
func NewRenderEffect(fn func()) {
	defaultPkgRuntime.NewRenderEffect(fn)
}

// Untrack runs fn without tracking reactive dependencies on the default Runtime.
func Untrack[T any](fn func() T) T {
	return defaultPkgRuntime.Untrack(fn)
}

// OnCleanup registers a function to be called when the current owner on the default Runtime is cleaned up or disposed.
func OnCleanup(fn func()) {
	defaultPkgRuntime.OnCleanup(fn)
}

// OnSettled registers a one-shot callback invoked after the default Runtime finishes all pending updates and effects.
func OnSettled(fn func()) {
	defaultPkgRuntime.OnSettled(fn)
}

// OnUserSettled registers a one-shot callback invoked after all user effects in the current wave have been processed.
func OnUserSettled(fn func()) {
	defaultPkgRuntime.OnUserSettled(fn)
}

// OnRenderSettled registers a one-shot callback invoked after all render effects in the current wave have been processed.
func OnRenderSettled(fn func()) {
	defaultPkgRuntime.OnRenderSettled(fn)
}

type Context[T any] struct {
	ctx *internal.Context
}

// NewContext creates a reactive context with an initial default value on the default Runtime.
func NewContext[T any](initial T) *Context[T] {
	return defaultPkgRuntime.NewContext(initial)
}

// Value retrieves the current value of the context in its bound Runtime, inheriting from ancestor owners.
func (c *Context[T]) Value() T {
	return as[T](c.ctx.Value())
}

// Set assigns a value for the context on the current owner in its bound Runtime.
func (c *Context[T]) Set(value T) {
	c.ctx.Set(value)
}

// ValueIn retrieves the context value from the active owner chain in the specified Runtime,
// allowing package-level Context keys to be shared across explicit Runtime instances.
func (c *Context[T]) ValueIn(r *Runtime) T {
	return as[T](c.ctx.ValueIn(r.rt))
}

// SetIn sets the context value on the active owner in the specified Runtime.
func (c *Context[T]) SetIn(r *Runtime, value T) {
	c.ctx.SetIn(r.rt, value)
}

type Owner struct {
	owner *internal.Owner
}

// NewOwner creates a new reactive Owner on the default Runtime.
func NewOwner() *Owner {
	return defaultPkgRuntime.NewOwner()
}

// Run executes fn within the lifecycle scope of this Owner.
func (o *Owner) Run(fn func() error) error { return o.owner.Run(fn) }

// Dispose disposes this Owner and all its children.
func (o *Owner) Dispose() { o.owner.Dispose() }

// OnCleanup registers a cleanup callback invoked once on recomputation or disposal.
func (o *Owner) OnCleanup(fn func()) { o.owner.OnCleanup(fn) }

// OnError registers a panic recovery listener for this Owner and its descendants.
func (o *Owner) OnError(fn func(any)) { o.owner.OnError(fn) }
