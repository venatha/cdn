package recorder

import (
	"cdn/pkg/filters"
	"net/http"
)

func NewRecorder(w http.ResponseWriter, c *filters.Context, onHeader filters.HandlerFunc) *ResponseRecorder {
	return &ResponseRecorder{
		ResponseWriter: w,
		c:              c,
		onHeader:       onHeader,
	}
}

type ResponseRecorder struct {
	http.ResponseWriter
	c           *filters.Context
	onHeader    filters.HandlerFunc
	wroteHeader bool
}

func (r *ResponseRecorder) WriteHeader(statusCode int) {
	if r.wroteHeader {
		return
	}
	if statusCode >= 100 && statusCode < 200 && statusCode != http.StatusSwitchingProtocols {
		r.ResponseWriter.WriteHeader(statusCode)
		return
	}
	r.wroteHeader = true

	r.c.Response = &filters.Response{
		StatusCode: statusCode,
		Header:     r.ResponseWriter.Header(),
	}
	r.onHeader(r.c)
	r.ResponseWriter.WriteHeader(statusCode)
}

func (r *ResponseRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}

	n, err := r.ResponseWriter.Write(b)
	r.c.Response.Bytes += int64(n)
	return n, err
}

func (r *ResponseRecorder) WroteHeader() bool {
	return r.wroteHeader
}

func (r *ResponseRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
