package cache

import (
	"bytes"
	"io"
	"net/http"
	"strconv"
	"time"
)

func serveObject(w http.ResponseWriter, r *http.Request, obj *Object) error {
	var body io.ReadSeeker = bytes.NewReader(obj.Body)
	if obj.File != nil {
		body = io.NewSectionReader(obj.File, obj.Offset, obj.Size)
	}
	return writeCached(w, r, obj.Status, obj.Header, obj.StoredAt, body, obj.Size)
}

func serveFill(w http.ResponseWriter, r *http.Request, f *fill) error {
	f.mu.Lock()
	status, header, length := f.status, f.header, f.length
	f.mu.Unlock()

	return writeCached(w, r, status, header, f.started, &fillReader{f: f}, length)
}

func servePass(w http.ResponseWriter, f *fill) error {
	defer f.pr.CloseWithError(errFillFailed)

	f.mu.Lock()
	status, header := f.status, f.header
	f.mu.Unlock()

	h := w.Header()
	for k, v := range header.Clone() {
		h[k] = v
	}
	w.WriteHeader(status)
	_, err := io.Copy(w, f.pr)
	return err
}

func writeCached(w http.ResponseWriter, r *http.Request, status int, header http.Header, storedAt time.Time, body io.ReadSeeker, length int64) error {
	h := w.Header()
	for k, v := range header.Clone() {
		h[k] = v
	}
	h.Set("Age", strconv.FormatInt(age(header, storedAt), 10))

	if status == http.StatusOK && (length >= 0 || r.Header.Get("Range") != "") {
		if _, ok := h["Content-Type"]; !ok {
			h["Content-Type"] = nil
		}
		modtime, _ := http.ParseTime(header.Get("Last-Modified"))
		http.ServeContent(w, r, "", modtime, body)
		return nil
	}

	w.WriteHeader(status)
	if r.Method == http.MethodHead {
		return nil
	}
	_, err := io.Copy(w, body)
	return err
}

func age(header http.Header, storedAt time.Time) int64 {
	return originAge(header) + int64(time.Since(storedAt).Seconds())
}
