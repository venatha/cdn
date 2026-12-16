package store

import "sync/atomic"

type Runtime struct {
	Domains map[string]*Site
}

var runtime atomic.Value

func GetRuntime() *Runtime {
	return runtime.Load().(*Runtime)
}

func SetRuntime(r *Runtime) {
	runtime.Store(r)
}
