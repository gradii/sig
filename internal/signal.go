package internal

import (
	"fmt"
	"reflect"
)

type SignalNode[T any] struct {
	Producer
	value T
	equal func(a, b T) bool
}

func (s *SignalNode[T]) Init(r *Runtime, initial T, equal func(a, b T) bool, debugName string) {
	flags := FlagNone
	if equal == nil && IsStrictlyComparable(reflect.TypeFor[T]()) {
		flags = FlagComparable
	}
	s.value = initial
	s.equal = equal
	s.initProducer(r, debugName, nil, flags)
}

func (s *SignalNode[T]) Read() T {
	s.producerAccessed()
	return s.Peek()
}

func (s *SignalNode[T]) Peek() T {
	s.valRLock()
	v := s.value
	s.valRUnlock()
	return v
}

func (s *SignalNode[T]) Write(v T) {
	r := s.rt
	r.AssertWritesAllowed()
	if r.isDisposed() {
		return
	}

	for {
		s.valRLock()
		oldVal := s.value
		oldVer := s.version
		eq := s.equal
		s.valRUnlock()

		if evalNodeEqual(&s.Producer, eq, oldVal, v) {
			return
		}

		s.valLock()
		if s.version == oldVer {
			s.value = v
			s.version++
			r.IncrementEpoch()
			s.valUnlock()
			break
		}
		s.valUnlock()
	}

	r.NotifySignalWrite(&s.Producer)
}

func (s *SignalNode[T]) Update(updater func(T) T) {
	r := s.rt
	r.AssertWritesAllowed()
	if r.isDisposed() {
		return
	}

	gid, st := r.tracker.enterUntracked()
	next := updater(s.Peek())
	r.tracker.leaveUntracked(gid, st)

	s.Write(next)
}

func (s *SignalNode[T]) FormatString() string {
	v := s.Peek()
	if s.debugName != "" {
		return fmt.Sprintf("[Signal (%s): %v]", s.debugName, v)
	}
	return fmt.Sprintf("[Signal: %v]", v)
}

func evalNodeEqual[T any](p *Producer, eq func(a, b T) bool, a, b T) bool {
	if eq != nil {
		return evalEqualSuspended(&p.rt.tracker, eq, a, b)
	}
	if p.HasFlag(FlagComparable) {
		return any(a) == any(b)
	}
	return DefaultPredicate(a, b)
}

// IsStrictlyComparable reports whether values of type t can always be compared with `==`
// without risking a runtime panic on uncomparable dynamic interface payloads.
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
