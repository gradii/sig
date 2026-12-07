package internal

import "sync/atomic"

var nextContextID atomic.Uint64

type Context struct {
	rt           *Runtime
	id           uint64
	defaultValue any
}

func (r *Runtime) NewContext(defaultValue any) *Context {
	return &Context{
		rt:           r,
		id:           nextContextID.Add(1),
		defaultValue: defaultValue,
	}
}

func (c *Context) Value() any {
	return c.ValueIn(c.rt)
}

func (c *Context) ValueIn(r *Runtime) any {
	owner := r.CurrentOwnerForLookup()

	for o := owner; o != nil; o = o.parent {
		if val, ok := o.getContext(c.id); ok {
			return val
		}
	}

	return c.defaultValue
}

func (c *Context) Set(value any) {
	c.SetIn(c.rt, value)
}

func (c *Context) SetIn(r *Runtime, value any) {
	if r.isDisposed() {
		return
	}

	owner := r.CurrentOwner()
	if owner != nil {
		owner.setContext(c.id, value)
	}
}
