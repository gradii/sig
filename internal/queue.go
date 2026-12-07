package internal

type EffectQueue struct {
	effects [2][]func()
}

func NewEffectQueue() *EffectQueue {
	return &EffectQueue{}
}

// Enqueue appends an effect callback. Caller must hold Runtime lock.
func (q *EffectQueue) Enqueue(typ EffectType, fn func()) {
	q.effects[typ] = append(q.effects[typ], fn)
}

// Take swaps out all queued effects of typ and resets the slot to nil so
// re-entrant Enqueue calls never overwrite an active iteration buffer or retain closures.
// Caller must hold Runtime lock.
func (q *EffectQueue) Take(typ EffectType) []func() {
	batch := q.effects[typ]
	q.effects[typ] = nil
	return batch
}

// HasPending reports whether any effect callbacks are queued. Caller must hold Runtime lock.
func (q *EffectQueue) HasPending() bool {
	return len(q.effects[EffectRender]) > 0 || len(q.effects[EffectUser]) > 0
}

// Clear drops all queued effects. Caller must hold Runtime lock.
func (q *EffectQueue) Clear() {
	q.effects[EffectRender] = nil
	q.effects[EffectUser] = nil
}

type SettledQueue struct {
	callbacks []func()
}

func NewSettledQueue() *SettledQueue {
	return &SettledQueue{}
}

// Enqueue appends a settled callback. Caller must hold Runtime lock.
func (q *SettledQueue) Enqueue(fn func()) {
	q.callbacks = append(q.callbacks, fn)
}

// Take swaps out all queued callbacks and resets the buffer to nil.
// Caller must hold Runtime lock.
func (q *SettledQueue) Take() []func() {
	batch := q.callbacks
	q.callbacks = nil
	return batch
}

// Clear drops all queued callbacks. Caller must hold Runtime lock.
func (q *SettledQueue) Clear() {
	q.callbacks = nil
}
