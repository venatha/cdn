package pullzone

import (
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	probeEvery   = 5 * time.Second
	probeTimeout = 2 * time.Second
	probeSamples = 12
	downAfter    = 2
	probeHost    = "mesh"
	probePath    = "/probe"
)

type probeState struct {
	samples []time.Duration
	fails   int
	down    bool
}

// Probe times a request to every other region's mesh listener. A region is marked down after downAfter failures in a row and up again on the next success.
func (cl *Client) Probe() {
	for range time.Tick(probeEvery) {
		if !cl.node.Ready() || cl.Self() == "" {
			continue
		}
		cl.mu.RLock()
		regions := cl.regions
		cl.mu.RUnlock()

		var wg sync.WaitGroup
		for _, region := range regions {
			wg.Go(func() { cl.probe(region) })
		}
		wg.Wait()
	}
}

func (cl *Client) probe(region *snapshotv1.Region) {
	var reused bool
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused }})

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+net.JoinHostPort(region.Addrs[0], cl.port)+probePath, nil)
	if err != nil {
		return
	}
	req.Host = probeHost
	start := time.Now()
	resp, err := cl.transport.RoundTrip(req)
	rtt := time.Since(start)
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			err = fmt.Errorf("unexpected status %d", resp.StatusCode)
		}
	}
	cl.record(region.Code, rtt, reused, err)
}

// record keeps the round trip only when the request reused a connection, so handshakes don't count.
func (cl *Client) record(code string, rtt time.Duration, reused bool, err error) {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if !cl.listedLocked(code) {
		return
	}
	p := cl.probes[code]
	if p == nil {
		p = &probeState{}
		cl.probes[code] = p
	}

	if err != nil {
		p.fails++
		if p.fails == downAfter {
			p.down, p.samples = true, nil
			metricUp.WithLabelValues(code).Set(0)
			metricRtt.DeleteLabelValues(code)
			log.WithFields(log.Fields{"region": code}).WithError(err).Warn("Pull zone down")
		}
		return
	}

	if p.down {
		log.WithFields(log.Fields{"region": code}).Info("Pull zone up")
	}
	p.fails, p.down = 0, false
	delete(cl.down, code)
	metricUp.WithLabelValues(code).Set(1)
	if reused {
		p.samples = append(p.samples, rtt)
		if len(p.samples) > probeSamples {
			p.samples = p.samples[1:]
		}
		metricRtt.WithLabelValues(code).Set(median(p.samples).Seconds())
	}
}

func (p *probeState) isDown() bool {
	return p != nil && p.down
}

// Latency is the median round trip to each region that is up.
func (cl *Client) Latency() []*snapshotv1.Latency {
	cl.mu.RLock()
	defer cl.mu.RUnlock()
	var out []*snapshotv1.Latency
	for code, p := range cl.probes {
		if !p.down && len(p.samples) > 0 {
			out = append(out, &snapshotv1.Latency{Region: code, RttUs: uint32(median(p.samples).Microseconds())})
		}
	}
	return out
}

func median(samples []time.Duration) time.Duration {
	sorted := slices.Sorted(slices.Values(samples))
	return sorted[len(sorted)/2]
}
