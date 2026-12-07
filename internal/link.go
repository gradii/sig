package internal

type DependencyLink struct {
	dep        *Producer
	sub        *Consumer
	depVersion uint64

	// Singly-linked forward dependency list owned by sub (producersHead .. producersTail),
	// or free-list pointer when sitting in sub.freeLinks.
	nextDep *DependencyLink

	// Doubly-linked reverse live-consumer list on dep (consumersHead .. consumersTail).
	// Populated ONLY while sub is Live (prevents dangling references blocking GC of destroyed watchers).
	prevSub *DependencyLink
	nextSub *DependencyLink
}

// isInLiveLocked reports whether l is currently attached to l.dep's live consumer list.
// Caller must hold Runtime.lock().
func (l *DependencyLink) isInLiveLocked() bool {
	return l.prevSub != nil || (l.dep != nil && l.dep.consumersHead == l)
}
