package internal

type DependencyLink struct {
	dep        *Signal
	sub        *Computed
	depVersion uint64

	prevDep *DependencyLink
	nextDep *DependencyLink

	prevSub *DependencyLink
	nextSub *DependencyLink
}
