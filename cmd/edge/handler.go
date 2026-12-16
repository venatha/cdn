package main

import (
	"cdn/pkg/filters"
	"cdn/pkg/recorder"
	"cdn/pkg/store"
	"crypto/rand"
	"net/http"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

func handler(w http.ResponseWriter, r *http.Request) {
	requestId := rand.Text()
	r.Header.Set("X-Request-Id", requestId)

	rt := store.GetRuntime()

	site, ok := rt.Domains[r.Host]
	if !ok {
		log.WithFields(log.Fields{
			"host":       r.Host,
			"request_id": requestId,
		}).Info("Unknown domain")
		metricUnknownDomain.Inc()
		setEdgeHeaders(w.Header(), requestId)
		http.Error(w, "unknown domain", 404)
		return
	}

	c := &filters.Context{
		Writer:    w,
		Request:   r,
		Site:      site,
		Vars:      map[string]any{},
		Start:     time.Now(),
		RequestId: requestId,
	}

	respChain := buildResponse(site.RespFilters, func(c *filters.Context) {})
	onHeader := func(c *filters.Context) {
		setEdgeHeaders(c.Response.Header, c.RequestId)
		if c.CacheStatus != "" {
			c.Response.Header.Set("X-Cache", strings.ToUpper(c.CacheStatus))
		}
		respChain(c)
	}
	rec := recorder.NewRecorder(w, c, onHeader)

	logChain := buildResponse(site.LogFilters, func(c *filters.Context) {})
	defer func() {
		logChain(c)
		recordRequest(c, site.Config.Domain)
	}()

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
}

func setEdgeHeaders(h http.Header, requestId string) {
	h.Set("X-Request-Id", requestId)
	if edgePop != "" {
		h.Set("X-Served-By", edgePop)
	}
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
