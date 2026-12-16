package filters

type HeaderFilter struct {
	headers map[string]string
}

func (h *HeaderFilter) HandleRequest(c *Context, next HandlerFunc) {
	for k, v := range h.headers {
		c.Request.Header.Set(k, v)
	}
	next(c)
}

func (h *HeaderFilter) HandleResponse(c *Context, next HandlerFunc) {
	for k, v := range h.headers {
		c.Response.Header.Set(k, v)
	}
	next(c)
}

func init() {
	Register("headers", PhaseTransform, func(cfg map[string]any) (any, error) {
		h := map[string]string{}
		for k, v := range cfg {
			if s, ok := v.(string); ok {
				h[k] = s
			}
		}
		return &HeaderFilter{headers: h}, nil
	})
}
