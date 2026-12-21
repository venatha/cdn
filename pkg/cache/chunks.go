package cache

import (
	"bytes"
	"cdn/pkg/filters"
	"cdn/pkg/peer"
	"cdn/pkg/store"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

const chunkSize = 2 << 20

var (
	errChanged     = errors.New("object changed at the origin")
	errChunkFailed = errors.New("chunk fetch failed")
)

// manifest describes an object stored in chunks. Chunk 0 is stored with it, later chunks under their own keys.
type manifest struct {
	base      string
	key       string
	header    http.Header
	storedAt  time.Time
	length    int64
	validator string
}

func manifestOf(base, key string, obj *Object) manifest {
	return manifest{base: base, key: key, header: obj.Header, storedAt: obj.StoredAt, length: obj.Length, validator: validator(obj.Header)}
}

// validator returns what If-Range can use to check every chunk comes from the same object.
func validator(h http.Header) string {
	if etag := h.Get("ETag"); etag != "" && !strings.HasPrefix(etag, "W/") {
		return etag
	}
	return h.Get("Last-Modified")
}

func chunkKey(key, validator string, n int64) string {
	return hash(key + "#" + validator + "#" + strconv.FormatInt(n, 10))
}

func chunkBounds(length, n int64) (int64, int64) {
	start := n * chunkSize
	return start, min(start+chunkSize, length) - 1
}

// serveChunked serves a chunked object to the client, reading chunk 0 from first and fetching later chunks only when needed.
func (s *Stage) serveChunked(c *filters.Context, site *store.Site, m manifest, first io.ReadCloser) {
	rd := &chunkReader{s: s, site: site, r: c.Request, m: m, first: first}
	defer rd.Close()

	_ = writeCached(c.Writer, c.Request, http.StatusOK, m.header, m.storedAt, rd, m.length)
	if rd.err == nil || c.Request.Context().Err() != nil {
		return
	}

	log.WithFields(log.Fields{"key": m.key, "request_id": c.RequestId}).WithError(rd.err).Error("Chunked response failed")
	if errors.Is(rd.err, errChanged) {
		s.invalidate(c.Request, m)
	}
	panic(http.ErrAbortHandler)
}

// sendManifest answers another node's request for a chunked object with its headers and chunk 0.
func sendManifest(c *filters.Context, m manifest, first io.Reader) {
	h := c.Writer.Header()
	for k, v := range m.header.Clone() {
		h[k] = v
	}
	h.Del("Content-Length")
	h.Set("Age", strconv.FormatInt(age(m.header, m.storedAt), 10))
	h.Set(peer.HeaderLength, strconv.FormatInt(m.length, 10))
	h.Set(peer.HeaderObject, m.key)
	h.Set(peer.HeaderValidator, m.validator)
	c.Writer.WriteHeader(http.StatusOK)

	if c.Request.Method == http.MethodHead {
		return
	}
	if _, err := io.Copy(c.Writer, first); err != nil {
		panic(http.ErrAbortHandler)
	}
}

// invalidate drops a manifest whose chunks no longer match the origin, so the next request fetches it again.
func (s *Stage) invalidate(r *http.Request, m manifest) {
	s.cache.removeKey(m.key)
	if s.peers == nil {
		return
	}
	resp, err := s.peers.Fetch(r.WithContext(context.WithoutCancel(r.Context())), m.base, http.Header{peer.HeaderInvalidate: {m.key}})
	if err == nil && resp != nil {
		resp.Body.Close()
	}
}

// chunk returns chunk n from offset, from this node, the chunk's owner, or the origin.
func (s *Stage) chunk(site *store.Site, r *http.Request, m manifest, n, offset int64) (io.ReadCloser, error) {
	key := chunkKey(m.key, m.validator, n)
	// A chunk's bytes never change for a given validator, so a stored chunk is used whatever its age.
	if obj, _ := s.cache.Lookup(key, r); obj != nil {
		return objectReader(obj, offset), nil
	}
	if s.peers == nil {
		return s.fillChunk(site, r, m, n, offset)
	}

	hot := s.cache.hot.hit(key)
	resp, err := s.peers.Fetch(r, key, http.Header{
		peer.HeaderChunk:     {strconv.FormatInt(n, 10)},
		peer.HeaderObject:    {m.key},
		peer.HeaderValidator: {m.validator},
		peer.HeaderLength:    {strconv.FormatInt(m.length, 10)},
		peer.HeaderOffset:    {strconv.FormatInt(offset, 10)},
	})
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return s.fillChunk(site, r, m, n, offset)
	}

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusPreconditionFailed:
		resp.Body.Close()
		return nil, errChanged
	default:
		resp.Body.Close()
		return nil, fmt.Errorf("chunk %d: owner returned %d", n, resp.StatusCode)
	}

	if hot && offset == 0 && resp.ContentLength > 0 {
		header := http.Header{"Content-Length": {strconv.FormatInt(resp.ContentLength, 10)}}
		return keepReader(resp.Body, resp.ContentLength, func(body []byte) {
			s.cache.keepHot(key, site.Config.Domain, r, header, body, hotTTL, 0)
		}), nil
	}
	return resp.Body, nil
}

// localChunk returns chunk n from this node's cache, filling it from the origin on a miss.
func (s *Stage) localChunk(site *store.Site, r *http.Request, m manifest, n, offset int64) (io.ReadCloser, error) {
	if obj, _ := s.cache.Lookup(chunkKey(m.key, m.validator, n), r); obj != nil {
		return objectReader(obj, offset), nil
	}
	return s.fillChunk(site, r, m, n, offset)
}

// fillChunk fetches chunk n from the origin, joining a fill already in progress.
func (s *Stage) fillChunk(site *store.Site, r *http.Request, m manifest, n, offset int64) (io.ReadCloser, error) {
	key := chunkKey(m.key, m.validator, n)
	start, end := chunkBounds(m.length, n)
	class := encodingClass(r.Header)
	req, cancel := chunkRequest(r, class, m.validator, start, end)
	cand := s.cache.newFill(key+"|"+class, key, key, site, req, nil, false)
	cand.chunk, cand.rangeStart, cand.rangeEnd = true, start, end

	f, leader := s.cache.joinFill(cand)
	if leader {
		go s.runFill(f, site, cancel)
	} else {
		cancel()
	}

	state := f.waitHeader()
	switch {
	case state == fillChanged:
		f.release()
		return nil, errChanged
	case state != fillStreaming || f.isError():
		f.release()
		return nil, errChunkFailed
	}
	return &fillReadCloser{fillReader: fillReader{f: f, pos: offset}}, nil
}

// serveChunkRequest answers another node's request for one chunk.
func (s *Stage) serveChunkRequest(c *filters.Context, site *store.Site) {
	h := c.Request.Header
	n, err1 := strconv.ParseInt(h.Get(peer.HeaderChunk), 10, 64)
	length, err2 := strconv.ParseInt(h.Get(peer.HeaderLength), 10, 64)
	offset, err3 := strconv.ParseInt(h.Get(peer.HeaderOffset), 10, 64)
	start, end := chunkBounds(length, n)
	c.CacheStatus = "hit"
	if err1 != nil || err2 != nil || err3 != nil || n < 0 || start >= length || offset < 0 || offset > end-start {
		http.Error(c.Writer, "invalid chunk request", http.StatusBadRequest)
		return
	}

	m := manifest{key: h.Get(peer.HeaderObject), validator: h.Get(peer.HeaderValidator), length: length}
	rd, err := s.localChunk(site, c.Request, m, n, offset)
	switch {
	case errors.Is(err, errChanged):
		c.Writer.WriteHeader(http.StatusPreconditionFailed)
		return
	case err != nil:
		c.Writer.WriteHeader(http.StatusBadGateway)
		return
	}
	defer rd.Close()

	c.Writer.Header().Set("Content-Length", strconv.FormatInt(end-start+1-offset, 10))
	c.Writer.WriteHeader(http.StatusOK)
	if _, err := io.Copy(c.Writer, rd); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func chunkRequest(r *http.Request, class, validator string, start, end int64) (*http.Request, context.CancelFunc) {
	out, cancel := fillRequest(r, class, nil)
	out.Header.Set("Range", "bytes="+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10))
	out.Header.Set("If-Range", validator)
	return out, cancel
}

type chunkReader struct {
	s     *Stage
	site  *store.Site
	r     *http.Request
	m     manifest
	first io.ReadCloser

	pos    int64
	cur    io.ReadCloser
	curPos int64
	curEnd int64
	err    error
}

func (rd *chunkReader) Read(p []byte) (int, error) {
	if rd.pos >= rd.m.length {
		return 0, io.EOF
	}
	if rd.cur == nil || rd.curPos != rd.pos {
		if err := rd.open(); err != nil {
			rd.err = err
			return 0, err
		}
	}

	p = p[:min(int64(len(p)), rd.curEnd-rd.pos)]
	n, err := rd.cur.Read(p)
	rd.pos += int64(n)
	rd.curPos += int64(n)
	if rd.curPos == rd.curEnd {
		rd.closeCur()
		err = nil
	} else if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		rd.err = err
	}
	return n, err
}

func (rd *chunkReader) open() error {
	rd.closeCur()
	n := rd.pos / chunkSize
	start, end := chunkBounds(rd.m.length, n)

	if n == 0 && rd.first != nil {
		first := rd.first
		rd.first = nil
		if _, err := io.CopyN(io.Discard, first, rd.pos); err != nil {
			first.Close()
			return err
		}
		rd.cur = first
	} else {
		cur, err := rd.s.chunk(rd.site, rd.r, rd.m, n, rd.pos-start)
		if err != nil {
			return err
		}
		rd.cur = cur
	}
	rd.curPos, rd.curEnd = rd.pos, end+1
	return nil
}

func (rd *chunkReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		rd.pos = offset
	case io.SeekCurrent:
		rd.pos += offset
	case io.SeekEnd:
		rd.pos = rd.m.length + offset
	}
	return rd.pos, nil
}

func (rd *chunkReader) closeCur() {
	if rd.cur != nil {
		rd.cur.Close()
		rd.cur = nil
	}
}

func (rd *chunkReader) Close() error {
	rd.closeCur()
	if rd.first != nil {
		rd.first.Close()
	}
	return nil
}

type fillReadCloser struct {
	fillReader
}

func (r *fillReadCloser) Close() error {
	r.f.release()
	return nil
}

type objectCloser struct {
	io.Reader
	obj *Object
}

func (o *objectCloser) Close() error {
	o.obj.Close()
	return nil
}

func objectReader(obj *Object, offset int64) io.ReadCloser {
	if obj.File != nil {
		return &objectCloser{Reader: io.NewSectionReader(obj.File, obj.Offset+offset, obj.Size-offset), obj: obj}
	}
	return &objectCloser{Reader: bytes.NewReader(obj.Body[min(offset, int64(len(obj.Body))):]), obj: obj}
}

type keepingReader struct {
	io.ReadCloser
	buf  bytes.Buffer
	want int64
	done func([]byte)
}

// keepReader passes rc through and calls done with the body once want bytes have been read.
func keepReader(rc io.ReadCloser, want int64, done func([]byte)) io.ReadCloser {
	return &keepingReader{ReadCloser: rc, want: want, done: done}
}

func (k *keepingReader) Read(p []byte) (int, error) {
	n, err := k.ReadCloser.Read(p)
	if k.done != nil {
		k.buf.Write(p[:n])
		if int64(k.buf.Len()) == k.want {
			k.done(k.buf.Bytes())
			k.done = nil
		}
	}
	return n, err
}
