package httpfeed

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/superfly/ltx"
)

// FeedIDHeader is the response header carrying the effective feed identity.
const FeedIDHeader = "Litestream-Feed-Id"

// metaResponse is the body of GET /v1/feeds/{feed}/meta.
type metaResponse struct {
	TXID ltx.TXID  `json:"txid"`
	Now  time.Time `json:"now"`
}

// listResponse is the body of GET /v1/feeds/{feed}/ltx.
type listResponse struct {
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

	// Every response for a recognized feed carries the feed identity,
	// errors included, so clients can detect misrouting on any response.
	w.Header().Set(FeedIDHeader, f.id)

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	switch {
	case len(segs) == 2 && segs[1] == "meta":
		s.serveMeta(w, r, f)
	case len(segs) == 2 && segs[1] == "ltx":
		s.serveList(w, r, f)
	case len(segs) == 4 && segs[1] == "ltx":
		s.serveFile(w, r, f, segs[2], segs[3])
	case len(segs) == 2 && segs[1] == "position":
		s.servePosition(w, r, f)
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

// serveMeta handles GET /v1/feeds/{feed}/meta.
func (s *Server) serveMeta(w http.ResponseWriter, r *http.Request, f *feed) {
	if err := f.refreshPosition(r.Context()); err != nil {
		s.logger.Warn("meta: position refresh failed", "feed", f.name, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	pos, _ := f.position()
	writeJSON(w, http.StatusOK, metaResponse{TXID: pos, Now: time.Now().UTC()})
}

// servePosition handles GET /v1/feeds/{feed}/position?after={txid}&timeout={dur}:
// a long-poll that responds 200 with one unpadded lowercase hex TXID line as
// soon as the published position exceeds after, or 204 when timeout elapses
// first. The timeout is capped by the server; the TXID is advisory and only
// ever wakes the follower's reconciliation.
func (s *Server) servePosition(w http.ResponseWriter, r *http.Request, f *feed) {
	q := r.URL.Query()

	var after ltx.TXID
	if v := q.Get("after"); v != "" {
		n, err := strconv.ParseUint(v, 16, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid after")
			return
		}
		after = ltx.TXID(n)
	}

	wait := s.maxPollTimeout
	if v := q.Get("timeout"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			writeError(w, http.StatusBadRequest, "invalid timeout")
			return
		}
		if d < wait {
			wait = d
		}
	}

	ctx := r.Context()

	// Refresh synchronously so a position published since the last tick
	// answers immediately.
	if err := f.refreshPosition(ctx); err != nil && ctx.Err() == nil {
		s.logger.Warn("position: refresh failed", "feed", f.name, "error", err)
	}

	pos, wake := f.position()
	if pos <= after {
		if !f.acquireWaiter() {
			writeError(w, http.StatusServiceUnavailable, "position waiter limit reached")
			return
		}
		defer f.releaseWaiter()

		timeout := time.NewTimer(wait)
		defer timeout.Stop()
		for pos <= after {
			select {
			case <-ctx.Done():
				return
			case <-timeout.C:
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(http.StatusNoContent)
				return
			case <-wake:
			}
			pos, wake = f.position()
		}
	}

	w.Header().Set("Content-Type", "text/plain")
	w.Header().Set("Cache-Control", "no-store")
	fmt.Fprintf(w, "%x\n", uint64(pos))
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

	writeJSON(w, http.StatusOK, listResponse{Level: level, Truncated: truncated, Files: files})
}

// serveFile handles GET /v1/feeds/{feed}/ltx/{level}/{min}-{max}.ltx.
// Anything that does not parse as a level in [0,9] plus an exact LTX
// filename is 404 before the filesystem is touched. Range handling (206,
// 416) is delegated to http.ServeContent; a zero modtime and no ETag keep
// all conditional-request (304) behavior disabled.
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

	file, err := os.Open(f.client.LTXFilePath(level, minTXID, maxTXID))
	if err != nil {
		if !os.IsNotExist(err) {
			s.logger.Warn("open ltx file failed", "feed", f.name, "level", level, "minTXID", minTXID, "maxTXID", maxTXID, "error", err)
		}
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	defer func() { _ = file.Close() }()

	h := w.Header()
	h.Set("Cache-Control", "public, max-age=31536000, immutable")
	h.Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, "", time.Time{}, file)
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
// must never contain filesystem paths or query credentials.
func writeError(w http.ResponseWriter, status int, msg string) {
	buf, _ := json.Marshal(map[string]string{"error": msg})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(buf, '\n'))
}
