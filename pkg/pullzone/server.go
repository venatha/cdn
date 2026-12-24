package pullzone

import (
	"cdn/pkg/filters"
	"cdn/pkg/mesh"
	"cdn/pkg/peer"
	"cdn/pkg/recorder"
	"cdn/pkg/store"
	"net/http"
	"time"
)

type Server struct {
	serve func(c *filters.Context, site *store.Site)
}

// NewServer returns the mesh listener other regions forward to. Callers authenticate with a mesh certificate from any region.
func NewServer(addr string, node *mesh.Node, serve func(c *filters.Context, site *store.Site)) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	return &http.Server{
		Addr:              addr,
		Handler:           &Server{serve: serve},
		TLSConfig:         node.ServerTLS(false),
		Protocols:         &protocols,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Host == probeHost && r.URL.Path == probePath {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	site, ok := store.GetRuntime().Site(store.NormaliseHost(r.Host))
	if !ok {
		http.Error(w, "unknown domain", http.StatusNotFound)
		return
	}
	if client := r.Header.Get(peer.HeaderClient); client != "" {
		r.RemoteAddr = client
	}
	r.Header.Del(peer.HeaderClient)

	c := &filters.Context{
		Request:   r,
		Site:      site,
		Vars:      map[string]any{},
		Start:     time.Now(),
		RequestId: r.Header.Get("X-Request-Id"),
	}
	c.Writer = recorder.NewRecorder(w, c, func(c *filters.Context) {
		c.Response.Header.Set(peer.HeaderCache, c.CacheStatus)
	})
	s.serve(c, site)
}
