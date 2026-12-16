package filters

import (
	"net/http"
	"time"
)

type Phase int

const (
	PhaseAccess Phase = iota
	PhaseWaf
	PhaseTransform
	PhaseResponse
	PhaseLog
	PhaseCount
)

type Context struct {
	Writer       http.ResponseWriter
	Request      *http.Request
	Site         interface{} // Will be *config.Site at runtime
	Vars         map[string]any
	Response     *Response
	CaptureLimit int
	Start        time.Time
	RequestId    string
	CacheStatus  string
}

type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	Captured   bool
	Bytes      int64
}

func (c *Context) Set(k string, v any) {
	c.Vars[k] = v
}

func (c *Context) Get(k string) (any, bool) {
	v, ok := c.Vars[k]
	return v, ok
}

type HandlerFunc func(*Context)

type RequestFilter interface {
	HandleRequest(*Context, HandlerFunc)
}

type ResponseFilter interface {
	HandleResponse(*Context, HandlerFunc)
}
