package store

import (
	"crypto/tls"
	"sync/atomic"
)

type Runtime struct {
	Domains map[string]*Site
	Certs   map[string]*tls.Certificate
}

var (
	runtime atomic.Value
	ready   atomic.Bool
)

func Ready() bool {
	return ready.Load()
}

func init() {
	SetRuntime(&Runtime{
		Domains: map[string]*Site{},
		Certs:   map[string]*tls.Certificate{},
	})
}

func GetRuntime() *Runtime {
	return runtime.Load().(*Runtime)
}

func SetRuntime(r *Runtime) {
	runtime.Store(r)
}
