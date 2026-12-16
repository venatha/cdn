package filters

import (
	"time"

	log "github.com/sirupsen/logrus"
)

type LoggingFilter struct{}

func (l *LoggingFilter) HandleResponse(c *Context, next HandlerFunc) {
	status := 0
	var bytes int64
	if c.Response != nil {
		status = c.Response.StatusCode
		bytes = c.Response.Bytes
	}

	log.Printf("[RES] %d %s %s %dms cache=%s bytes=%d id=%s", status, c.Request.Host, c.Request.URL.Path,
		time.Since(c.Start).Milliseconds(), c.CacheStatus, bytes, c.RequestId)
	next(c)
}

func init() {
	Register("logging", PhaseLog, func(cfg map[string]any) (any, error) {
		return &LoggingFilter{}, nil
	})
}
