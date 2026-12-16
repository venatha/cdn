package main

import (
	"cdn/pkg/filters"
	"cdn/pkg/recorder"
	"cdn/pkg/store"
	"net/http"

	log "github.com/sirupsen/logrus"
)

func handler(w http.ResponseWriter, r *http.Request) {
	rt := store.GetRuntime()

	site, ok := rt.Domains[r.Host]
	if !ok {
		log.Infof("Unknown domain: %s", r.Host)
		http.Error(w, "unknown domain", 404)
		return
	}

	c := &filters.Context{
		Writer:  w,
		Request: r,
		Site:    site,
		Vars:    map[string]any{},
	}

	respChain := buildResponse(site.RespFilters, func(c *filters.Context) {})

	final := func(c *filters.Context) {
		rec := recorder.NewRecorder(w, c, respChain)

		// If response already set (e.g., cache hit), skip origin call
		if c.Response != nil {
			body := c.Response.Body
			for k, v := range c.Response.Header {
				w.Header()[k] = v
			}
			rec.WriteHeader(c.Response.StatusCode)
			if _, err := rec.Write(body); err != nil {
				log.WithError(err).Error("Failed to write response")
			}
			return
		}

		site.Proxy.ServeHTTP(rec, c.Request)
	}

	reqChain := buildRequest(site.ReqFilters, final)
	reqChain(c)
}
