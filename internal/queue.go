package internal

type EffectType int

const (
	EffectRender EffectType = iota
	EffectUser
)

// EffectQueue is a double-buffered, zero-allocation typed queue for scheduled effects.
// All methods require the caller to hold Runtime.lock().
type EffectQueue struct {
	active [2][]*Consumer
	spare  [2][]*Consumer
}

func NewEffectQueue() *EffectQueue {
	return &EffectQueue{}
}

func (q *EffectQueue) Enqueue(typ EffectType, c *Consumer) {
	q.active[typ] = append(q.active[typ], c)
}

func (q *EffectQueue) Take(typ EffectType) []*Consumer {
	batch := q.active[typ]
	if len(batch) == 0 {
		return nil
	}
	q.active[typ] = q.spare[typ][:0]
	q.spare[typ] = nil
	return batch
}

func (q *EffectQueue) Recycle(typ EffectType, batch []*Consumer) {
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

func NewSettledQueue() *SettledQueue {
	return &SettledQueue{}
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
