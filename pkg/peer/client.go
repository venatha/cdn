package peer

import (
	"cdn/pkg/mesh"
	"cdn/pkg/ring"
	"net"
	"net/http"
	"net/url"
	"time"

	log "github.com/sirupsen/logrus"
)

var HopHeaders = []string{"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

type Client struct {
	node      *mesh.Node
	ring      *ring.Ring
	transport *http.Transport
}

func NewClient(node *mesh.Node, r *ring.Ring) *Client {
	var protocols http.Protocols
	protocols.SetHTTP2(true)
	dialer := &net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}

	return &Client{
		node: node,
		ring: r,
		transport: &http.Transport{
			DialContext:     dialer.DialContext,
			TLSClientConfig: node.ClientTLS(true),
			Protocols:       &protocols,
			HTTP2:           &http.HTTP2Config{SendPingTimeout: 5 * time.Second, PingTimeout: 2 * time.Second},
		},
	}
}

// Fetch sends r, plus the extra headers, to the owner of key, moving on to the next ranked node while owners are down or draining.
// It returns a nil response when this node should serve the request itself, including while it has no mesh certificate.
func (cl *Client) Fetch(r *http.Request, key string, extra http.Header) (*http.Response, error) {
	if !cl.node.Ready() {
		return nil, nil
	}
	for {
		m, ok := cl.ring.Owner(key)
		if !ok {
			return nil, nil
		}

		fields := log.Fields{"peer": m.Name, "addr": m.Addr, "request_id": r.Header.Get("X-Request-Id")}
		resp, err := cl.send(r, m, extra)
		if err != nil {
			if r.Context().Err() != nil {
				return nil, err
			}
			log.WithFields(fields).WithError(err).Warn("Peer unreachable")
			metricPeerRequests.WithLabelValues(m.Name, "error").Inc()
			cl.ring.MarkDown(m.Name)
			continue
		}

		if _, ok := resp.Header[HeaderCache]; !ok {
			resp.Body.Close()
			if resp.StatusCode == http.StatusMisdirectedRequest {
				metricPeerRequests.WithLabelValues(m.Name, "draining").Inc()
				cl.ring.MarkDown(m.Name)
				continue
			}
			log.WithFields(fields).WithFields(log.Fields{"status": resp.StatusCode}).Warn("Peer refused request")
			metricPeerRequests.WithLabelValues(m.Name, "refused").Inc()
			return nil, nil
		}

		metricPeerRequests.WithLabelValues(m.Name, "ok").Inc()
		return resp, nil
	}
}

func (cl *Client) send(r *http.Request, m ring.Member, extra http.Header) (*http.Response, error) {
	out := r.Clone(r.Context())
	out.URL = &url.URL{Scheme: "https", Host: m.Addr, Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery}
	out.Host = r.Host
	out.RequestURI = ""
	out.Body, out.ContentLength = nil, 0
	for _, h := range HopHeaders {
		out.Header.Del(h)
	}
	for k, v := range extra {
		out.Header[k] = v
	}
	out.Header.Set(HeaderClient, r.RemoteAddr)
	return cl.transport.RoundTrip(out)
}
