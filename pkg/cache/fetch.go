package cache

import (
	"net/http"
	"time"
)

type teeWriter struct {
	client      http.ResponseWriter
	header      http.Header
	cache       *Cache
	key         string
	domain      string
	maxBytes    int64
	ttl         time.Duration
	store       *Writer
	wroteHeader bool
	clientErr   bool
}

func (t *teeWriter) Header() http.Header {
	return t.header
}

func (t *teeWriter) WriteHeader(status int) {
	if t.wroteHeader || (status >= 100 && status < 200) {
		return
	}
	t.wroteHeader = true

	if status == http.StatusOK {
		t.store = t.cache.NewWriter(t.key, t.domain, t.maxBytes, status, t.header.Clone(), t.ttl)
	}

	h := t.client.Header()
	for k, v := range t.header {
		h[k] = v
	}
	t.client.WriteHeader(status)
}

func (t *teeWriter) Write(b []byte) (int, error) {
	if !t.wroteHeader {
		t.WriteHeader(http.StatusOK)
	}
	if t.store != nil {
		t.store.Write(b)
	}

	n, err := t.client.Write(b)
	if err != nil {
		t.clientErr = true
	}
	return n, err
}

func (t *teeWriter) Unwrap() http.ResponseWriter {
	return t.client
}

func (t *teeWriter) finish() {
	if t.store == nil {
		return
	}
	if t.clientErr {
		t.store.Abort()
		return
	}
	t.store.Commit()
}

func (t *teeWriter) abort() {
	if t.store != nil {
		t.store.Abort()
	}
}
