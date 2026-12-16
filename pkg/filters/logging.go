package filters

import (
	"log"
	"time"
)

type LoggingFilter struct{}

func (l *LoggingFilter) HandleRequest(c *Context, next HandlerFunc) {
	start := time.Now()
	log.Println("[REQ]", c.Request.Host, c.Request.URL.Path)
	c.Set("request_start", start)
	next(c)
}

func (l *LoggingFilter) HandleResponse(c *Context, next HandlerFunc) {
	next(c)

	duration := time.Duration(0)
	if start, ok := c.Get("request_start"); ok {
		duration = time.Since(start.(time.Time))
	}

	log.Printf("[RES] %d %s %s %dms", c.Response.StatusCode, c.Request.Host, c.Request.URL.Path, duration.Milliseconds())
}

func init() {
	Register("logging", func(cfg map[string]any) (any, error) {
		return &LoggingFilter{}, nil
	})
}
