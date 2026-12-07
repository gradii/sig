//go:build wasm

package internal

import "runtime"

func getGID() int64 {
	var buf [128]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if n <= len(prefix) {
		panic("sig: failed to parse goroutine id from runtime.Stack")
	}

	var id int64
	var digits int
	for i := len(prefix); i < n; i++ {
		b := buf[i]
		if b < '0' || b > '9' {
			break
		}
		id = id*10 + int64(b-'0')
		digits++
	}
	if digits == 0 || id <= 0 {
		panic("sig: invalid goroutine id parsed from runtime.Stack")
	}
	return id
}
