package internal

type EffectType uint8

const (
	EffectRender EffectType = iota
	EffectUser
)

// EffectQueue is a double-buffered, zero-allocation typed queue for scheduled effects.
// All methods require the caller to hold Runtime.lock().
type EffectQueue struct {
	active [2][]*EffectNode
	spare  [2][]*EffectNode
}

func (q *EffectQueue) Enqueue(typ EffectType, e *EffectNode) {
	q.active[typ] = append(q.active[typ], e)
}

func (q *EffectQueue) Take(typ EffectType) []*EffectNode {
	batch := q.active[typ]
	if len(batch) == 0 {
		return nil
	}
	q.active[typ] = q.spare[typ][:0]
	q.spare[typ] = nil
	return batch
}

func (q *EffectQueue) Recycle(typ EffectType, batch []*EffectNode) {
	clear(batch)
	if cap(batch) > cap(q.spare[typ]) {
		q.spare[typ] = batch[:0]
	}
}

func (q *EffectQueue) HasPending() bool {
	return len(q.active[EffectRender]) > 0 || len(q.active[EffectUser]) > 0
}

func (q *EffectQueue) Clear() {
	for typ := range 2 {
		clear(q.active[typ])
		q.active[typ] = q.active[typ][:0]
		clear(q.spare[typ])
		q.spare[typ] = q.spare[typ][:0]
	}
}

type SettledQueue struct {
	callbacks []func()
}

func (q *SettledQueue) Enqueue(fn func()) {
	q.callbacks = append(q.callbacks, fn)
}

func (q *SettledQueue) Take() []func() {
	batch := q.callbacks
	q.callbacks = nil
	return batch
}

func (q *SettledQueue) Clear() {
	q.callbacks = nil
}
