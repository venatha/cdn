package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
)

func buildKey(r *http.Request, generation int) string {
	key := strconv.Itoa(generation) + ":" + r.Host + r.URL.Path + "?" + r.URL.Query().Encode()
	hashSum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hashSum[:])
}
