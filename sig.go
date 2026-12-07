package sig

import "github.com/AnatoleLucet/sig/internal"

func as[T any](v any) T {
	if v == nil {
		var zero T
		return zero
	}
	return v.(T)
}

type readonlyReader[T any] interface {
	Read() T
	FormatString() string
}

type linkedNodeHandle[D any] interface {
	readonlyReader[D]
	Write(D)
	Update(func(D) D)
	consumerPtr() *internal.Consumer
}

type linkedNodeAdapter[S, D any] struct {
	*internal.LinkedSignalNode[S, D]
}

func (a linkedNodeAdapter[S, D]) consumerPtr() *internal.Consumer {
	return &a.Consumer
}

// ReadonlySignal is a read-only view of a writable Signal or LinkedSignal.
type ReadonlySignal[T any] struct {
	reader readonlyReader[T]
}

// Read returns the current value of the underlying signal, tracking the dependency if within a reactive context.
func (r *ReadonlySignal[T]) Read() T {
	return r.reader.Read()
}

// String formats the current signal value and optional DebugName.
func (r *ReadonlySignal[T]) String() string {
	return r.reader.FormatString()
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
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	return &Signal[T]{
		node: internal.NewSignalNode(r.rt, initial, opts.Predicate, opts.DebugName),
	}
}

// NewComputed creates a strictly read-only, lazily evaluated derived signal bound to this Runtime.
func (r *Runtime) NewComputed[T any](compute func() T, options ...SignalOptions[T]) *Computed[T] {
	var opts SignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	return &Computed[T]{
		node: internal.NewComputedNode(r.rt, compute, opts.Predicate, opts.DebugName),
	}
}

// NewLinkedSignal creates a writable derived signal whose value automatically resets whenever
// dependencies read by compute change, while allowing manual Write/Update overrides in between.
func (r *Runtime) NewLinkedSignal[T any](compute func() T, options ...LinkedSignalOptions[T]) *LinkedSignal[T] {
	var opts LinkedSignalOptions[T]
	if len(options) > 0 {
		opts = options[0]
	}
	node := internal.NewLinkedSignalNode(
		r.rt,
		compute,
		func(src T, _ T, _ T, _ bool) T { return src },
		opts.Predicate,
		opts.DebugName,
		opts.Set,
	)
	return &LinkedSignal[T]{
		node: linkedNodeAdapter[T, T]{node},
	}
}

// NewLinkedSignalWithPrev creates a writable derived signal from an explicit source function and
// a computation function that receives both the new source value and the previous {Source, Value} pair.
func (r *Runtime) NewLinkedSignalWithPrev[S, D any](
	source func() S,
	compute func(src S, prev *LinkedPrevious[S, D]) D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	var opts LinkedSignalOptions[D]
	if len(options) > 0 {
		opts = options[0]
	}
	node := internal.NewLinkedSignalNode(
		r.rt,
		source,
		func(src S, prevSrc S, prevVal D, hasPrev bool) D {
			if !hasPrev {
				return compute(src, nil)
			}
			p := LinkedPrevious[S, D]{Source: prevSrc, Value: prevVal}
			return compute(src, &p)
		},
		opts.Predicate,
		opts.DebugName,
		opts.Set,
	)
	return &LinkedSignal[D]{
		node: linkedNodeAdapter[S, D]{node},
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
	DebugName string
}

type LinkedSignalOptions[D any] struct {
	Predicate func(a, b D) bool
	DebugName string
	// Set optionally intercepts Write and Update calls on a LinkedSignal, receiving the proposed
	// new value and rawSet to apply an internal state update directly (or route writes upstream).
	Set func(value D, rawSet func(D))
}

type LinkedPrevious[S, D any] struct {
	Source S
	Value  D
}

type Signal[T any] struct {
	node *internal.SignalNode[T]
}

// NewSignal creates a read/write signal on the default Runtime.
func NewSignal[T any](initial T, options ...SignalOptions[T]) *Signal[T] {
	return defaultPkgRuntime.NewSignal(initial, options...)
}

// Read returns the current value of the signal, tracking the dependency if within a reactive context.
func (s *Signal[T]) Read() T {
	return s.node.Read()
}

// Write updates the signal value and notifies dependents if changed according to its predicate.
func (s *Signal[T]) Write(v T) {
	s.node.Write(v)
}

// Update computes and writes a new value based on the current value without tracking the read.
func (s *Signal[T]) Update(updater func(prev T) T) {
	s.node.Update(updater)
}

// AsReadonly returns a read-only projection of this signal.
func (s *Signal[T]) AsReadonly() *ReadonlySignal[T] {
	return &ReadonlySignal[T]{reader: s.node}
}

// String formats the current signal value and optional DebugName.
func (s *Signal[T]) String() string {
	return s.node.FormatString()
}

// Computed is a strictly read-only, lazily evaluated memoized signal.
type Computed[T any] struct {
	node *internal.ComputedNode[T]
}

// NewComputed creates a derived memoized signal on the default Runtime.
func NewComputed[T any](compute func() T, options ...SignalOptions[T]) *Computed[T] {
	return defaultPkgRuntime.NewComputed(compute, options...)
}

// Read returns the up-to-date value of the computed signal, pulling pending upstream updates if needed.
func (c *Computed[T]) Read() T {
	return c.node.Read()
}

// String formats the current computed value and optional DebugName.
func (c *Computed[T]) String() string {
	return c.node.FormatString()
}

// LinkedSignal is a writable derived signal that resets when upstream dependencies change.
type LinkedSignal[T any] struct {
	node linkedNodeHandle[T]
}

// NewLinkedSignal creates a writable derived signal on the default Runtime.
func NewLinkedSignal[T any](compute func() T, options ...LinkedSignalOptions[T]) *LinkedSignal[T] {
	return defaultPkgRuntime.NewLinkedSignal(compute, options...)
}

// NewLinkedSignalWithPrev creates a writable derived signal with previous {Source, Value} access on the default Runtime.
func NewLinkedSignalWithPrev[S, D any](
	source func() S,
	compute func(src S, prev *LinkedPrevious[S, D]) D,
	options ...LinkedSignalOptions[D],
) *LinkedSignal[D] {
	return defaultPkgRuntime.NewLinkedSignalWithPrev(source, compute, options...)
}

// Read returns the up-to-date value of the linked signal, tracking the dependency if within a reactive context.
func (l *LinkedSignal[T]) Read() T {
	return l.node.Read()
}

// Write manually overrides the linked signal's current value until its upstream dependencies next change.
func (l *LinkedSignal[T]) Write(v T) {
	l.node.Write(v)
}

// Update pulls the latest value without tracking and writes back the updated value.
func (l *LinkedSignal[T]) Update(updater func(prev T) T) {
	l.node.Update(updater)
}

// AsReadonly returns a read-only projection of this linked signal.
func (l *LinkedSignal[T]) AsReadonly() *ReadonlySignal[T] {
	return &ReadonlySignal[T]{reader: l.node}
}

// String formats the current linked signal value and optional DebugName.
func (l *LinkedSignal[T]) String() string {
	return l.node.FormatString()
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
