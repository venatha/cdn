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

// maxLoops is how many times a request may already have passed through the CDN to an origin.
const maxLoops = 3

func handler(w http.ResponseWriter, r *http.Request) {
	requestId := rand.Text()
	r.Header.Set("X-Request-Id", requestId)

	rt := store.GetRuntime()

	host := store.NormaliseHost(r.Host)
	site, ok := rt.Site(host)
	if !ok {
		log.WithFields(log.Fields{
			"host":       host,
			"request_id": requestId,
		}).Info("Unknown domain")
		metricUnknownDomain.Inc()
		setEdgeHeaders(w.Header(), requestId)
		http.Error(w, "unknown domain", 404)
		return
	}

	if store.LoopCount(r.Header) >= maxLoops {
		log.WithFields(log.Fields{"host": host, "request_id": requestId}).Warn("Request loop detected")
		metricLoops.Inc()
		setEdgeHeaders(w.Header(), requestId)
		http.Error(w, "loop detected", http.StatusLoopDetected)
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
	c.Writer = rec

	logChain := buildResponse(site.LogFilters, func(c *filters.Context) {})
	defer func() {
		logChain(c)
		recordRequest(c, site.Config.Domain)
	}()

	upstream := func(c *filters.Context) {
		site.Proxy.ServeHTTP(rec, c.Request)
	}

	cacheStage := func(c *filters.Context) {
		edgeCache.Handle(c, site, upstream)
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
	if region := edgeZones.Self(); region != "" {
		h.Set("X-Served-By", region)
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
