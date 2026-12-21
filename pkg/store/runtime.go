package store

import (
	"crypto/tls"
	"net"
	"strings"
	"sync/atomic"
)

type Runtime struct {
	Domains map[string]*Site
	Certs   map[string]*tls.Certificate
}

var (
	runtime  atomic.Value
	ready    atomic.Bool
	draining atomic.Bool
)

func Ready() bool {
	return ready.Load()
}

func Draining() bool {
	return draining.Load()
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

func NormaliseHost(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return strings.TrimSuffix(strings.ToLower(host), ".")
}

// HostMatches reports whether host is hostname, or one label under it when hostname is *.parent.
func HostMatches(hostname string, host string) bool {
	if strings.Contains(host, "*") {
		return false
	}
	if host == hostname {
		return true
	}
	return strings.HasPrefix(hostname, "*.") && wildcardFor(host) == hostname
}

func wildcardFor(host string) string {
	_, parent, ok := strings.Cut(host, ".")
	if !ok || parent == "" {
		return ""
	}
	return "*." + parent
}

func (r *Runtime) Site(host string) (*Site, bool) {
	if site, ok := r.Domains[host]; ok {
		return site, true
	}
	site, ok := r.Domains[wildcardFor(host)]
	return site, ok
}

func (r *Runtime) Cert(serverName string) (*tls.Certificate, bool) {
	if cert, ok := r.Certs[serverName]; ok {
		return cert, true
	}
	if cert, ok := r.Certs[wildcardFor(serverName)]; ok {
		return cert, true
	}
	cert, ok := r.Certs["default"]
	return cert, ok
}
