package recorder

import (
	"cdn/pkg/filters"
	"net/http"
)

func NewRecorder() *ResponseRecorder {
	return &ResponseRecorder{
		header: make(http.Header),
		status: 200,
	}
}

type ResponseRecorder struct {
	header http.Header
	body   []byte
	status int
}

func (r *ResponseRecorder) Header() http.Header { return r.header }

func (r *ResponseRecorder) Write(b []byte) (int, error) {
	r.body = append(r.body, b...)
	return len(b), nil
}

func (r *ResponseRecorder) WriteHeader(statusCode int) {
	r.status = statusCode
}

func (r *ResponseRecorder) ToResponse() *filters.Response {
	return &filters.Response{
		StatusCode: r.status,
		Header:     r.header,
		Body:       r.body,
	}
}
