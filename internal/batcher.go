package internal

func (r *Runtime) IsBatching() bool {
	st := r.peekScope()
	return st != nil && st.batchDepth > 0
}

func (r *Runtime) NewBatch(fn func()) {
	if r.isDisposed() {
		return
	}

	gid, st := r.enterScope()
	defer r.leaveScope(gid)

	st.batchDepth++
	defer func() {
		st.batchDepth--
		if st.batchDepth == 0 && st.batchDirty {
			st.batchDirty = false
			r.Schedule(true)
		}
	}()

	fn()
}
