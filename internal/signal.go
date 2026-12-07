package internal

import (
	"iter"
	"reflect"
	"sync"
)

type Signal struct {
	*ReactiveNode

	mu        sync.RWMutex
	value     any
	version   uint64
	computed  *Computed
	subsHead  *DependencyLink
	predicate func(a, b any) bool
}

func (r *Runtime) NewSignal(initial any, predicate func(a, b any) bool) *Signal {
	if predicate == nil {
		predicate = DefaultPredicate
	}
	return &Signal{
		ReactiveNode: r.NewNode(),
		value:        initial,
		predicate:    predicate,
	}
}

func (s *Signal) lock() {
	if !s.rt.singleThreaded {
		s.mu.Lock()
	}
}

func (s *Signal) unlock() {
	if !s.rt.singleThreaded {
		s.mu.Unlock()
	}
}

func (s *Signal) rlock() {
	if !s.rt.singleThreaded {
		s.mu.RLock()
	}
}

func (s *Signal) runlock() {
	if !s.rt.singleThreaded {
		s.mu.RUnlock()
	}
}

func (s *Signal) Read() any {
	s.rt.tracker.Track(s)
	return s.Value()
}

func (s *Signal) Value() any {
	s.rlock()
	v := s.value
	s.runlock()
	return v
}

func (s *Signal) Version() uint64 {
	s.rlock()
	ver := s.version
	s.runlock()
	return ver
}

func (s *Signal) Write(v any) {
	r := s.rt
	if r.isDisposed() {
		return
	}

	for {
		s.rlock()
		oldVal := s.value
		oldVer := s.version
		pred := s.predicate
		s.runlock()

		if pred(oldVal, v) {
			return
		}

		s.lock()
		if s.version == oldVer {
			s.value = v
			s.version++
			s.unlock()
			break
		}
		s.unlock()
	}

	r.lock()
	if r.disposed {
		r.unlock()
		return
	}
	r.propagateSignalChangeLocked(s)
	r.unlock()

	r.Schedule(true)
}

func (s *Signal) Subs() iter.Seq[*Computed] {
	return func(yield func(*Computed) bool) {
		s.rlock()
		var snapshot []*Computed
		for link := s.subsHead; link != nil; link = link.nextSub {
			snapshot = append(snapshot, link.sub)
		}
		s.runlock()

		for _, sub := range snapshot {
			if !yield(sub) {
				return
			}
		}
	}
}

// addSubLink appends link to s's subscriber list. Caller must hold s.lock().
func (s *Signal) addSubLink(link *DependencyLink) {
	if s.subsHead == nil {
		s.subsHead = link
		link.prevSub = link // tail stored on head.prevSub
		link.nextSub = nil
	} else {
		tail := s.subsHead.prevSub
		tail.nextSub = link
		link.prevSub = tail
		link.nextSub = nil
		s.subsHead.prevSub = link
	}
}

func (s *Signal) removeSubLink(link *DependencyLink) {
	s.lock()
	defer s.unlock()

	if link.prevSub == nil {
		return
	}

	if link.prevSub == link {
		s.subsHead = nil
		link.prevSub = nil
		link.nextSub = nil
		return
	}

	if link == s.subsHead {
		s.subsHead = link.nextSub
	} else {
		link.prevSub.nextSub = link.nextSub
	}

	if link.nextSub != nil {
		link.nextSub.prevSub = link.prevSub
	} else if s.subsHead != nil {
		s.subsHead.prevSub = link.prevSub
	}

	link.prevSub = nil
	link.nextSub = nil
}

func (s *Signal) SetPredicate(predicate func(a, b any) bool) {
	if predicate == nil {
		predicate = DefaultPredicate
	}
	s.lock()
	s.predicate = predicate
	s.unlock()
}

func ComparablePredicate(a, b any) bool {
	return a == b
}

// IsStrictlyComparable reports whether values of type t can always be compared with `==`
// inside an `any` interface without risking a runtime panic on dynamic interface payloads.
func IsStrictlyComparable(t reflect.Type) bool {
	if t == nil {
		return false
	}
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128,
		reflect.String,
		reflect.Pointer, reflect.UnsafePointer,
		reflect.Chan:
		return true
	case reflect.Array:
		return IsStrictlyComparable(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if !IsStrictlyComparable(t.Field(i).Type) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func DefaultPredicate(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}

	aVal := reflect.ValueOf(a)
	bVal := reflect.ValueOf(b)

	aType := aVal.Type()
	if aType != bVal.Type() {
		return false
	}

	if IsStrictlyComparable(aType) {
		return a == b
	}

	return reflect.DeepEqual(a, b)
}
