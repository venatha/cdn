package peer

import (
	"cdn/pkg/filters"
	"cdn/pkg/ring"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	log "github.com/sirupsen/logrus"
)

var hopHeaders = []string{"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"}

type Client struct {
	key       string
	ring      *ring.Ring
	transport *http.Transport
}

func NewClient(key string, r *ring.Ring) *Client {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	dialer := &net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}

	return &Client{
		key:  key,
		ring: r,
		transport: &http.Transport{
			DialContext: dialer.DialContext,
			Protocols:   &protocols,
			HTTP2:       &http.HTTP2Config{SendPingTimeout: 5 * time.Second, PingTimeout: 2 * time.Second},
		},
	}
}

// Forward serves the request from the key's owner, moving on to the next ranked node while owners are down or draining.
// It returns false when this node should serve the request itself.
func (cl *Client) Forward(c *filters.Context, key string) bool {
	for {
		m, ok := cl.ring.Owner(key)
		if !ok {
			return false
		}

		fields := log.Fields{"peer": m.Name, "addr": m.Addr, "request_id": c.RequestId}
		resp, err := cl.send(c.Request, m)
		if err != nil {
			if c.Request.Context().Err() != nil {
				return true
			}
			log.WithFields(fields).WithError(err).Warn("Peer unreachable")
			metricPeerRequests.WithLabelValues(m.Name, "error").Inc()
			cl.ring.MarkDown(m.Name)
			continue
		}

		if _, ok := resp.Header[headerCache]; !ok {
			resp.Body.Close()
			if resp.StatusCode == http.StatusMisdirectedRequest {
				metricPeerRequests.WithLabelValues(m.Name, "draining").Inc()
				cl.ring.MarkDown(m.Name)
				continue
			}
			log.WithFields(fields).WithFields(log.Fields{"status": resp.StatusCode}).Warn("Peer refused request")
			metricPeerRequests.WithLabelValues(m.Name, "refused").Inc()
			return false
		}

		metricPeerRequests.WithLabelValues(m.Name, "ok").Inc()
		cl.copy(c, resp, fields)
		return true
	}
}

func (cl *Client) send(r *http.Request, m ring.Member) (*http.Response, error) {
	out := r.Clone(r.Context())
	out.URL = &url.URL{Scheme: "http", Host: m.Addr, Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery}
	out.Host = r.Host
	out.RequestURI = ""
	out.Body, out.ContentLength = nil, 0
	for _, h := range hopHeaders {
		out.Header.Del(h)
	}
	out.Header.Set(headerKey, cl.key)
	out.Header.Set(headerClient, r.RemoteAddr)
	return cl.transport.RoundTrip(out)
}

func (cl *Client) copy(c *filters.Context, resp *http.Response, fields log.Fields) {
	defer resp.Body.Close()

	c.CacheStatus = resp.Header.Get(headerCache)
	resp.Header.Del(headerCache)

	h := c.Writer.Header()
	for k, v := range resp.Header {
		h[k] = v
	}
	c.Writer.WriteHeader(resp.StatusCode)

	if _, err := io.Copy(c.Writer, resp.Body); err != nil {
		if !errors.Is(err, context.Canceled) && c.Request.Context().Err() == nil {
			log.WithFields(fields).WithError(err).Error("Peer response failed")
		}
		panic(http.ErrAbortHandler)
	}
}
