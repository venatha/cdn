package store

import (
	"cdn/pkg/netguard"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"time"
)

type countingBody struct {
	io.ReadCloser
	domain string
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	metricOriginBytes.WithLabelValues(b.domain).Add(float64(n))
	return n, err
}

type timedTransport struct {
	next http.RoundTripper
}

func (t *timedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()
	resp, err := t.next.RoundTrip(req)
	if err == nil {
		metricOriginDuration.Observe(time.Since(start).Seconds())
	}
	return resp, err
}

func newTransport(skipVerify bool) http.RoundTripper {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   netguard.Control,
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DialContext = dialer.DialContext
	t.MaxIdleConnsPerHost = 64
	t.TLSClientConfig = &tls.Config{InsecureSkipVerify: skipVerify}
	return &timedTransport{next: t}
}
