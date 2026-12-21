package store

import (
	"net/http"
	"strings"
)

// cdnId marks requests this CDN sent to an origin (RFC 8586), so an origin that points back at the CDN can't loop forever.
const cdnId = "m247-cdn"

// LoopCount is how many times a request has already passed through this CDN to an origin.
func LoopCount(h http.Header) int {
	n := 0
	for _, v := range h.Values("CDN-Loop") {
		for _, part := range strings.Split(v, ",") {
			id, _, _ := strings.Cut(part, ";")
			if strings.TrimSpace(id) == cdnId {
				n++
			}
		}
	}
	return n
}
