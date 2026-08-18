package httpfeed

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

// metaResponse is the body of GET /v1/feeds/{feed}/meta.
type metaResponse struct {
	FeedID string    `json:"feed_id"`
	TXID   ltx.TXID  `json:"txid"`
	Now    time.Time `json:"now"`
}

// listResponse is the body of GET /v1/feeds/{feed}/ltx.
type listResponse struct {
	FeedID    string         `json:"feed_id"`
	Level     int            `json:"level"`
	Truncated bool           `json:"truncated"`
	Files     []listFileInfo `json:"files"`
}

// listFileInfo is one entry in a listResponse.
type listFileInfo struct {
	Level     int       `json:"level"`
	MinTXID   ltx.TXID  `json:"min_txid"`
	MaxTXID   ltx.TXID  `json:"max_txid"`
	Size      int64     `json:"size"`
	CreatedAt time.Time `json:"created_at"`
}

// serveHTTP routes /v1/feeds/{feed}/... requests. Routing never touches the
// filesystem before the feed name, level, and filename validate exactly
// against the configured feed set and the strict LTX filename grammar.
func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "/v1/feeds/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	segs := strings.Split(strings.TrimPrefix(r.URL.Path, prefix), "/")

	name := segs[0]
	if !feedNameRegex.MatchString(name) {
		writeError(w, http.StatusNotFound, "feed not found")
		return
	}
	f, ok := s.feeds[name]
	if !ok {
		writeError(w, http.StatusNotFound, "feed not found")
		return
	}

	// Every response for a known feed carries the feed identity, errors
	// included, so clients can detect history resets on any response.
	id, _ := f.state()
	w.Header().Set("Litestream-Feed-Id", id)

	// Authentication applies uniformly to every endpoint.
	if !s.authenticate(w, r, f) {
		return
	}

	var route string
	var handler func(http.ResponseWriter, *http.Request, *feed)
	switch {
	case len(segs) == 2 && segs[1] == "meta":
		route, handler = "meta", s.serveMeta
	case len(segs) == 2 && segs[1] == "ltx":
		route, handler = "list", s.serveList
	case len(segs) == 4 && segs[1] == "ltx":
		route = "file"
		handler = func(w http.ResponseWriter, r *http.Request, f *feed) {
			s.serveFile(w, r, f, segs[2], segs[3])
		}
	case len(segs) == 2 && segs[1] == "events":
		route, handler = "events", s.serveEvents
	default:
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	if !allowMethod(w, r, route) {
		return
	}

	requestsTotalCounterVec.WithLabelValues(f.name, route).Inc()
	cw := &countingWriter{ResponseWriter: w}
	defer func() {
		responseBytesCounterVec.WithLabelValues(f.name, route).Add(float64(cw.n))
	}()
	handler(cw, r, f)
}

// allowMethod enforces GET, plus HEAD where meaningful (not on the SSE
// stream). Everything else gets 405.
func allowMethod(w http.ResponseWriter, r *http.Request, route string) bool {
	switch r.Method {
	case http.MethodGet:
		return true
	case http.MethodHead:
		if route != "events" {
			return true
		}
	}
	allow := "GET, HEAD"
	if route == "events" {
		allow = "GET"
	}
	w.Header().Set("Allow", allow)
	writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	return false
}

// serveMeta handles GET /v1/feeds/{feed}/meta.
func (s *Server) serveMeta(w http.ResponseWriter, r *http.Request, f *feed) {
	if err := f.refreshPosition(r.Context()); err != nil {
		s.logger.Warn("meta: position refresh failed", "feed", f.name, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	id, pos := f.state()
	writeJSON(w, http.StatusOK, metaResponse{FeedID: id, TXID: pos, Now: time.Now().UTC()})
}

// serveList handles GET /v1/feeds/{feed}/ltx?level={level}&seek={txid}.
func (s *Server) serveList(w http.ResponseWriter, r *http.Request, f *feed) {
	q := r.URL.Query()

	levelStr := q.Get("level")
	level, err := strconv.Atoi(levelStr)
	if levelStr == "" || err != nil || level < 0 || level > 9 {
		writeError(w, http.StatusBadRequest, "invalid level")
		return
	}

	var seek ltx.TXID
	if v := q.Get("seek"); v != "" {
		if seek, err = ltx.ParseTXID(v); err != nil {
			writeError(w, http.StatusBadRequest, "invalid seek")
			return
		}
	}

	itr, err := f.client.LTXFiles(r.Context(), level, seek, false)
	if err != nil {
		s.logger.Warn("list ltx files failed", "feed", f.name, "level", level, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	defer func() { _ = itr.Close() }()

	files := make([]listFileInfo, 0)
	truncated := false
	for itr.Next() {
		if len(files) >= s.maxListEntries {
			truncated = true
			break
		}
		info := itr.Item()
		files = append(files, listFileInfo{
			Level:     info.Level,
			MinTXID:   info.MinTXID,
			MaxTXID:   info.MaxTXID,
			Size:      info.Size,
			CreatedAt: info.CreatedAt.UTC(),
		})
	}

	id, _ := f.state()
	writeJSON(w, http.StatusOK, listResponse{FeedID: id, Level: level, Truncated: truncated, Files: files})
}

// serveFile handles GET /v1/feeds/{feed}/ltx/{level}/{min}-{max}.ltx.
// Anything that does not parse as a level in [0,9] plus an exact LTX
// filename is 404 before the filesystem is touched.
func (s *Server) serveFile(w http.ResponseWriter, r *http.Request, f *feed, levelSeg, filename string) {
	level, err := strconv.Atoi(levelSeg)
	if err != nil || level < 0 || level > 9 || strconv.Itoa(level) != levelSeg {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	minTXID, maxTXID, err := ltx.ParseFilename(filename)
	if err != nil {
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	fi, err := os.Stat(f.client.LTXFilePath(level, minTXID, maxTXID))
	if err != nil {
		if !os.IsNotExist(err) {
			s.logger.Warn("stat ltx file failed", "feed", f.name, "level", level, "minTXID", minTXID, "maxTXID", maxTXID, "error", err)
		}
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	size := fi.Size()

	// LTX files are immutable so the identity plus size is a strong ETag.
	etag := fmt.Sprintf(`"%d-%s-%s-%d"`, level, minTXID, maxTXID, size)
	h := w.Header()
	h.Set("ETag", etag)
	h.Set("Cache-Control", "public, max-age=31536000, immutable")
	h.Set("Accept-Ranges", "bytes")

	if match := r.Header.Get("If-None-Match"); match != "" && etagMatches(match, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	offset, length, status := int64(0), size, http.StatusOK
	if rangeHdr := r.Header.Get("Range"); rangeHdr != "" {
		off, n, ok, err := parseRange(rangeHdr, size)
		if err != nil {
			h.Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			writeError(w, http.StatusRequestedRangeNotSatisfiable, "requested range not satisfiable")
			return
		} else if ok {
			offset, length, status = off, n, http.StatusPartialContent
			h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", off, off+n-1, size))
		}
	}

	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Length", strconv.FormatInt(length, 10))

	if r.Method == http.MethodHead {
		w.WriteHeader(status)
		return
	}

	var rdOffset, rdSize int64
	if status == http.StatusPartialContent {
		rdOffset, rdSize = offset, length
	}
	rc, err := f.client.OpenLTXFile(r.Context(), level, minTXID, maxTXID, rdOffset, rdSize)
	if err != nil {
		h.Del("Content-Length")
		if errors.Is(err, os.ErrNotExist) {
			writeError(w, http.StatusNotFound, "not found")
		} else {
			s.logger.Warn("open ltx file failed", "feed", f.name, "level", level, "minTXID", minTXID, "maxTXID", maxTXID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal error")
		}
		return
	}
	defer func() { _ = rc.Close() }()

	w.WriteHeader(status)
	if _, err := io.Copy(w, rc); err != nil {
		s.logger.Debug("copy ltx file interrupted", "feed", f.name, "error", err)
	}
}

// serveEvents handles GET /v1/feeds/{feed}/events?after={txid}: an advisory
// SSE stream of position advances. Events carry no data needed for
// correctness and may be duplicated, coalesced, or lost.
func (s *Server) serveEvents(w http.ResponseWriter, r *http.Request, f *feed) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	id, _ := f.state()

	// Resume point: the after query parameter always wins over
	// Last-Event-ID. A malformed or foreign-feed Last-Event-ID is ignored
	// (resume is best-effort), but a malformed explicit after is an error.
	var after ltx.TXID
	if v := r.URL.Query().Get("after"); v != "" {
		txid, err := ltx.ParseTXID(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid after")
			return
		}
		after = txid
	} else if lei := r.Header.Get("Last-Event-ID"); lei != "" {
		if feedID, txidStr, found := strings.Cut(lei, ":"); found && feedID == id {
			if txid, err := ltx.ParseTXID(txidStr); err == nil {
				after = txid
			}
		}
	}

	ch, ok := f.subscribe()
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "event connection limit reached")
		return
	}
	defer f.unsubscribe(ch)

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	// Emit the current position immediately when it is newer than the
	// requested resume point.
	if err := f.refreshPosition(r.Context()); err != nil {
		s.logger.Warn("events: position refresh failed", "feed", f.name, "error", err)
	}
	last := after
	if _, pos := f.state(); pos > last {
		if err := writeEvent(w, litestream.Position{FeedID: id, TXID: pos}); err != nil {
			return
		}
		eventsTotalCounterVec.WithLabelValues(f.name).Inc()
		flusher.Flush()
		last = pos
	}

	heartbeat := time.NewTicker(s.heartbeatEvery)
	defer heartbeat.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case pos := <-ch:
			if pos.TXID <= last {
				continue
			}
			last = pos.TXID
			if err := writeEvent(w, pos); err != nil {
				return
			}
			eventsTotalCounterVec.WithLabelValues(f.name).Inc()
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := io.WriteString(w, ":hb\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// writeEvent writes one SSE position event frame.
func writeEvent(w io.Writer, pos litestream.Position) error {
	data, err := json.Marshal(pos)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "id: %s:%s\nevent: position\ndata: %s\n\n", pos.FeedID, pos.TXID, data)
	return err
}

// etagMatches reports whether an If-None-Match header matches the ETag.
func etagMatches(header, etag string) bool {
	for _, v := range strings.Split(header, ",") {
		v = strings.TrimSpace(v)
		v = strings.TrimPrefix(v, "W/")
		if v == "*" || v == etag {
			return true
		}
	}
	return false
}

// parseRange parses a single-part byte range header against size. It
// returns ok=false for a syntactically invalid header, which is ignored and
// served as a full 200 response (per RFC 9110). It returns a non-nil error
// for ranges that must be refused with 416: multipart ranges and
// unsatisfiable ranges.
func parseRange(header string, size int64) (offset, length int64, ok bool, err error) {
	const prefix = "bytes="
	if !strings.HasPrefix(header, prefix) {
		return 0, 0, false, nil
	}
	spec := strings.TrimSpace(strings.TrimPrefix(header, prefix))
	if strings.Contains(spec, ",") {
		return 0, 0, false, errors.New("multipart ranges not supported")
	}
	i := strings.Index(spec, "-")
	if i < 0 {
		return 0, 0, false, nil
	}
	startStr, endStr := spec[:i], spec[i+1:]

	// Suffix range: last N bytes.
	if startStr == "" {
		n, perr := strconv.ParseInt(endStr, 10, 64)
		if perr != nil || n < 0 {
			return 0, 0, false, nil
		}
		if n == 0 || size == 0 {
			return 0, 0, false, errors.New("unsatisfiable range")
		}
		if n > size {
			n = size
		}
		return size - n, n, true, nil
	}

	start, perr := strconv.ParseInt(startStr, 10, 64)
	if perr != nil || start < 0 {
		return 0, 0, false, nil
	}
	if start >= size {
		return 0, 0, false, errors.New("unsatisfiable range")
	}
	if endStr == "" {
		return start, size - start, true, nil
	}
	end, perr := strconv.ParseInt(endStr, 10, 64)
	if perr != nil || end < start {
		return 0, 0, false, nil
	}
	if end >= size {
		end = size - 1
	}
	return start, end - start + 1, true, nil
}

// writeJSON writes a JSON response body.
func writeJSON(w http.ResponseWriter, status int, v any) {
	buf, err := json.Marshal(v)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(buf, '\n'))
}

// writeError writes a JSON error body: {"error": "<message>"}. Messages
// must never contain filesystem paths, tokens, or query credentials.
func writeError(w http.ResponseWriter, status int, msg string) {
	buf, _ := json.Marshal(map[string]string{"error": msg})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(buf, '\n'))
}

// countingWriter counts response body bytes for metrics while preserving
// http.Flusher for SSE streams.
type countingWriter struct {
	http.ResponseWriter
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n += int64(n)
	return n, err
}

func (w *countingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
