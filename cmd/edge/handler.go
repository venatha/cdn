package main

import (
	"cdn/pkg/filters"
	"cdn/pkg/recorder"
	"cdn/pkg/store"
	"net/http"
	"time"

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
		Start:   time.Now(),
	}

	respChain := buildResponse(site.RespFilters, func(c *filters.Context) {})
	rec := recorder.NewRecorder(w, c, respChain)

	upstream := func(c *filters.Context) {
		// If response already set (e.g., cache hit), skip origin call
		if c.Response != nil {
			writeResponse(rec, c.Response)
			return
		}
		site.Proxy.ServeHTTP(rec, c.Request)
	}

	cacheStage := func(c *filters.Context) {
		edgeCache.Handle(c, site.Config.Cache, upstream)
	}

	reqChain := buildRequest(site.ReqFilters, cacheStage)
	reqChain(c)

	// A request filter answered without calling next (e.g., access denied)
	if c.Response != nil && !rec.WroteHeader() {
		writeResponse(rec, c.Response)
	}

	logChain := buildResponse(site.LogFilters, func(c *filters.Context) {})
	logChain(c)
}

func writeResponse(rec *recorder.ResponseRecorder, resp *filters.Response) {
	body := resp.Body
	for k, v := range resp.Header {
		rec.Header()[k] = v
	}
	rec.WriteHeader(resp.StatusCode)
	if _, err := rec.Write(body); err != nil {
		log.WithError(err).Error("Failed to write response")
	}
}
