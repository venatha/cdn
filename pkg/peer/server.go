package peer

import (
	"cdn/pkg/config"
	"cdn/pkg/filters"
	"cdn/pkg/mesh"
	"cdn/pkg/recorder"
	"cdn/pkg/store"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"
)

const (
	HeaderClient     = "X-Cdn-Client-Addr"
	HeaderCache      = "X-Cdn-Cache"
	HeaderTtl        = "X-Cdn-Ttl"
	HeaderLength     = "X-Cdn-Length"
	HeaderObject     = "X-Cdn-Object"
	HeaderValidator  = "X-Cdn-Validator"
	HeaderChunk      = "X-Cdn-Chunk"
	HeaderOffset     = "X-Cdn-Offset"
	HeaderInvalidate = "X-Cdn-Invalidate"
)

type Server struct {
	serve func(c *filters.Context, site *store.Site)
}

// NewServer returns the peer listener bound to this node's address in peer_network, and that address for other nodes to dial.
// Peers authenticate with mesh certificates for this region.
func NewServer(cfg config.Edge, node *mesh.Node, serve func(c *filters.Context, site *store.Site)) (*http.Server, string, error) {
	ip, err := localIP(cfg.PeerNetwork)
	if err != nil {
		return nil, "", err
	}
	_, port, err := net.SplitHostPort(cfg.PeerAddr)
	if err != nil {
		return nil, "", err
	}
	addr := net.JoinHostPort(ip.String(), port)

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(true)
	srv := &http.Server{
		Addr:              addr,
		Handler:           &Server{serve: serve},
		TLSConfig:         node.ServerTLS(true),
		Protocols:         &protocols,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	return srv, addr, nil
}

func localIP(network string) (net.IP, error) {
	_, cidr, err := net.ParseCIDR(network)
	if err != nil {
		return nil, fmt.Errorf("peer_network: %w", err)
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	for _, a := range addrs {
		if ipNet, ok := a.(*net.IPNet); ok && cidr.Contains(ipNet.IP) {
			return ipNet.IP, nil
		}
	}
	return nil, fmt.Errorf("no interface address in peer_network %s", network)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if store.Draining() {
		http.Error(w, "draining", http.StatusMisdirectedRequest)
		return
	}
	site, ok := store.GetRuntime().Site(store.NormaliseHost(r.Host))
	if !ok {
		http.Error(w, "unknown domain", http.StatusNotFound)
		return
	}

	if client := r.Header.Get(HeaderClient); client != "" {
		r.RemoteAddr = client
	}
	r.Header.Del(HeaderClient)

	c := &filters.Context{
		Request:   r,
		Site:      site,
		Vars:      map[string]any{},
		Start:     time.Now(),
		RequestId: r.Header.Get("X-Request-Id"),
	}
	c.Writer = recorder.NewRecorder(w, c, func(c *filters.Context) {
		c.Response.Header.Set(HeaderCache, c.CacheStatus)
		if ttl, ok := c.Get("cache_ttl"); ok {
			c.Response.Header.Set(HeaderTtl, strconv.FormatInt(int64(ttl.(time.Duration)/time.Second), 10))
		}
	})
	s.serve(c, site)
}
