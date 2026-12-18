package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

func buildKey(generation int64, host string, u *url.URL) string {
	key := strconv.FormatInt(generation, 10) + ":" + host + u.Path + "?" + u.Query().Encode()
	return hash(key)
}

func variantKey(base string, vary []string, h http.Header) string {
	var b strings.Builder
	b.WriteString(base)
	for _, name := range vary {
		b.WriteString("|" + name + "=")
		if name == "Accept-Encoding" {
			b.WriteString(encodingClass(h))
		} else {
			b.WriteString(strings.TrimSpace(strings.Join(h.Values(name), ",")))
		}
	}
	return hash(b.String())
}

func parseVary(h http.Header) ([]string, bool) {
	var vary []string
	for _, value := range h.Values("Vary") {
		for _, name := range strings.Split(value, ",") {
			name = http.CanonicalHeaderKey(strings.TrimSpace(name))
			if name == "*" {
				return nil, true
			}
			if name != "" && !slices.Contains(vary, name) {
				vary = append(vary, name)
			}
		}
	}
	slices.Sort(vary)
	return vary, false
}

func encodingClass(h http.Header) string {
	ae := strings.ToLower(strings.Join(h.Values("Accept-Encoding"), ","))
	switch {
	case strings.Contains(ae, "br"):
		return "br"
	case strings.Contains(ae, "gzip"):
		return "gzip"
	}
	return "identity"
}

func originEncoding(class string) string {
	if class == "br" {
		return "br, gzip"
	}
	return class
}

func hash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
