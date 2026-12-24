package pullzone

import (
	"cdn/pkg/mesh"
	"cdn/pkg/peer"
	"cdn/pkg/snapshot/snapshotv1"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const downFor = 10 * time.Second

// Client forwards requests for domains this region doesn't cache to the nearest pull zone over the mesh.
type Client struct {
	node      *mesh.Node
	port      string
	transport *http.Transport

	mu      sync.RWMutex
	self    string
	regions []*snapshotv1.Region
	down    map[string]time.Time
	probes  map[string]*probeState
}

// NewClient dials other regions on the same port as this node's mesh listener.
func NewClient(node *mesh.Node, meshAddr string) (*Client, error) {
	_, port, err := net.SplitHostPort(meshAddr)
	if err != nil {
		return nil, err
	}
	var protocols http.Protocols
	protocols.SetHTTP2(true)
	dialer := &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}

	return &Client{
		node:   node,
		port:   port,
		down:   map[string]time.Time{},
		probes: map[string]*probeState{},
		transport: &http.Transport{
			DialContext:     dialer.DialContext,
			TLSClientConfig: node.ClientTLS(false),
			Protocols:       &protocols,
			HTTP2:           &http.HTTP2Config{SendPingTimeout: 5 * time.Second, PingTimeout: 2 * time.Second},
		},
	}, nil
}

func (cl *Client) Update(r *snapshotv1.Regions) {
	cl.mu.Lock()
	cl.self, cl.regions = r.Self, r.Regions
	for code := range cl.probes {
		if !cl.listedLocked(code) {
			delete(cl.probes, code)
			metricUp.DeleteLabelValues(code)
			metricRtt.DeleteLabelValues(code)
		}
	}
	cl.mu.Unlock()
	log.WithFields(log.Fields{"self": r.Self, "regions": len(r.Regions)}).Info("Regions updated")
}

// Self is this node's region code, empty until the distributor has sent it.
func (cl *Client) Self() string {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	return cl.self
}

// Local reports whether this region caches a domain whose pull zones are regions. A node that doesn't know its region yet caches everything.
func (cl *Client) Local(regions []string) bool {
	self := cl.Self()
	return self == "" || slices.Contains(regions, self)
}

// Fetch sends r to the nearest pull zone in regions that isn't marked down, moving on to the next while they fail.
// It returns a nil response when none could serve it, so the caller goes to the origin.
func (cl *Client) Fetch(r *http.Request, regions []string) (*http.Response, error) {
	if !cl.node.Ready() {
		return nil, nil
	}
	for _, region := range cl.candidates(regions) {
		fields := log.Fields{"region": region.Code, "request_id": r.Header.Get("X-Request-Id")}
		resp, err := cl.send(r, region)
		if err != nil {
			if r.Context().Err() != nil {
				return nil, err
			}
			log.WithFields(fields).WithError(err).Warn("Pull zone unreachable")
			metricRequests.WithLabelValues(region.Code, "error").Inc()
			cl.markDown(region.Code)
			continue
		}
		if _, ok := resp.Header[peer.HeaderCache]; !ok {
			resp.Body.Close()
			log.WithFields(fields).WithFields(log.Fields{"status": resp.StatusCode}).Warn("Pull zone refused request")
			metricRequests.WithLabelValues(region.Code, "refused").Inc()
			continue
		}
		metricRequests.WithLabelValues(region.Code, "ok").Inc()
		return resp, nil
	}
	return nil, nil
}

func (cl *Client) candidates(regions []string) []*snapshotv1.Region {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	now := time.Now()
	var out []*snapshotv1.Region
	for _, region := range cl.regions {
		if slices.Contains(regions, region.Code) && now.After(cl.down[region.Code]) && !cl.probes[region.Code].isDown() {
			out = append(out, region)
		}
	}
	return out
}

func (cl *Client) listedLocked(code string) bool {
	return slices.ContainsFunc(cl.regions, func(region *snapshotv1.Region) bool { return region.Code == code })
}

func (cl *Client) markDown(code string) {
	cl.mu.Lock()
	cl.down[code] = time.Now().Add(downFor)
	cl.mu.Unlock()
}

func (cl *Client) send(r *http.Request, region *snapshotv1.Region) (*http.Response, error) {
	out := r.Clone(r.Context())
	out.URL = &url.URL{Scheme: "https", Host: net.JoinHostPort(region.Addrs[0], cl.port), Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery}
	out.Host = r.Host
	out.RequestURI = ""
	out.Body, out.ContentLength = nil, 0
	for _, h := range peer.HopHeaders {
		out.Header.Del(h)
	}
	out.Header.Set(peer.HeaderClient, r.RemoteAddr)
	return cl.transport.RoundTrip(out)
}
