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

	log.WithFields(log.Fields{
		"status":      status,
		"host":        c.Request.Host,
		"path":        c.Request.URL.Path,
		"duration_ms": time.Since(c.Start).Milliseconds(),
		"cache":       c.CacheStatus,
		"bytes":       bytes,
		"request_id":  c.RequestId,
	}).Info("Request")
	next(c)
}

func init() {
	Register("logging", PhaseLog, func(cfg map[string]any) (any, error) {
		return &LoggingFilter{}, nil
	})
}
