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

func NewSignalNode[T any](r *Runtime, initial T, equal func(a, b T) bool, debugName string) *SignalNode[T] {
	if equal == nil {
		equal = DefaultEqual[T]()
	}
	s := &SignalNode[T]{
		value: initial,
		equal: equal,
	}
	s.initProducer(r, debugName, nil)
	return s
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

		var isEqual bool
		r.tracker.RunSuspended(func() {
			isEqual = eq(oldVal, v)
		})
		if isEqual {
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

	var next T
	r.tracker.RunUntracked(func() {
		next = updater(s.Peek())
	})
	s.Write(next)
}

func (s *SignalNode[T]) FormatString() string {
	v := s.Peek()
	if s.debugName != "" {
		return fmt.Sprintf("[Signal (%s): %v]", s.debugName, v)
	}
	return fmt.Sprintf("[Signal: %v]", v)
}

func EqualComparable[T any](a, b T) bool {
	return any(a) == any(b)
}

func EqualFallback[T any](a, b T) bool {
	return DefaultPredicate(a, b)
}

func DefaultEqual[T any]() func(a, b T) bool {
	if IsStrictlyComparable(reflect.TypeFor[T]()) {
		return EqualComparable[T]
	}
	return EqualFallback[T]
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
