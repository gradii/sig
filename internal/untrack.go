package internal

func (r *Runtime) Untrack(fn func()) {
	if r.isDisposed() {
		return
	}
	r.tracker.RunUntracked(fn)
}
