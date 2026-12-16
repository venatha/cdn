package store

import (
	"crypto/tls"
	"net/http"
	"time"
)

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
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = 64
	t.TLSClientConfig = &tls.Config{InsecureSkipVerify: skipVerify}
	return &timedTransport{next: t}
}
