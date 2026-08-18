package httpfeed

import (
	"net/http"
	"strings"

	"github.com/benbjohnson/litestream/httpauth"
)

// authenticate applies the feed's auth mode uniformly to every endpoint,
// including the SSE stream and range requests. It writes the error response
// and returns false when the request is rejected. Raw tokens never appear
// in logs, errors, or metrics.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request, f *feed) bool {
	switch f.authMode {
	case httpauth.ModeNone:
		return true
	case httpauth.ModeBearer:
		if token, ok := bearerToken(r.Header.Get("Authorization")); ok && f.verifier.VerifyToken(token) {
			return true
		}
		authFailuresCounterVec.WithLabelValues(f.name).Inc()
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return false
	default:
		// Unreachable: NewServer validates the mode.
		writeError(w, http.StatusInternalServerError, "internal error")
		return false
	}
}

// bearerToken extracts the token from an "Authorization: Bearer <token>"
// header. The scheme is matched case-insensitively.
func bearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return "", false
	}
	return header[len(prefix):], true
}
