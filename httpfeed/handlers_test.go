package httpfeed_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

type listResult struct {
	FeedID    string `json:"feed_id"`
	Level     int    `json:"level"`
	Truncated bool   `json:"truncated"`
	Files     []struct {
		Level     int    `json:"level"`
		MinTXID   string `json:"min_txid"`
		MaxTXID   string `json:"max_txid"`
		Size      int64  `json:"size"`
		CreatedAt string `json:"created_at"`
	} `json:"files"`
}

func decodeList(t *testing.T, body []byte) listResult {
	t.Helper()
	var out listResult
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode listing %q: %v", body, err)
	}
	return out
}

func TestServer_List(t *testing.T) {
	root := t.TempDir()
	// Write out of order; the listing must sort by min_txid ascending.
	writeLTX(t, root, 0, 3, 4, []byte("cc"))
	writeLTX(t, root, 0, 1, 1, []byte("aa"))
	writeLTX(t, root, 0, 2, 2, []byte("bb"))
	writeLTX(t, root, 1, 1, 4, []byte("compacted"))

	_, url := startServer(t, newConfig(noneFeed("db0", root)))
	feedID := metaFeedID(t, url, "db0")

	t.Run("Order", func(t *testing.T) {
		resp, body := httpGet(t, url+"/v1/feeds/db0/ltx?level=0")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		out := decodeList(t, body)
		if out.FeedID != feedID {
			t.Fatalf("feed_id=%q, want %q", out.FeedID, feedID)
		}
		if out.Level != 0 || out.Truncated {
			t.Fatalf("level=%d truncated=%v", out.Level, out.Truncated)
		}
		if len(out.Files) != 3 {
			t.Fatalf("got %d files, want 3", len(out.Files))
		}
		wantMin := []string{"0000000000000001", "0000000000000002", "0000000000000003"}
		wantMax := []string{"0000000000000001", "0000000000000002", "0000000000000004"}
		for i, f := range out.Files {
			if f.MinTXID != wantMin[i] || f.MaxTXID != wantMax[i] {
				t.Fatalf("file %d = %s-%s, want %s-%s", i, f.MinTXID, f.MaxTXID, wantMin[i], wantMax[i])
			}
			if f.Level != 0 {
				t.Fatalf("file %d level=%d", i, f.Level)
			}
			if f.Size <= 0 {
				t.Fatalf("file %d size=%d", i, f.Size)
			}
			if ts, err := time.Parse(time.RFC3339Nano, f.CreatedAt); err != nil || ts.IsZero() {
				t.Fatalf("file %d created_at=%q: %v", i, f.CreatedAt, err)
			}
		}
	})

	t.Run("Seek", func(t *testing.T) {
		resp, body := httpGet(t, url+"/v1/feeds/db0/ltx?level=0&seek=0000000000000002")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		out := decodeList(t, body)
		if len(out.Files) != 2 {
			t.Fatalf("got %d files, want 2", len(out.Files))
		}
		if out.Files[0].MinTXID != "0000000000000002" {
			t.Fatalf("first file min=%s", out.Files[0].MinTXID)
		}
	})

	t.Run("OtherLevel", func(t *testing.T) {
		resp, body := httpGet(t, url+"/v1/feeds/db0/ltx?level=1")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		out := decodeList(t, body)
		if out.Level != 1 || len(out.Files) != 1 {
			t.Fatalf("level=%d files=%d", out.Level, len(out.Files))
		}
	})

	t.Run("EmptyLevel", func(t *testing.T) {
		resp, body := httpGet(t, url+"/v1/feeds/db0/ltx?level=5")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s, want 200 for empty level", resp.StatusCode, body)
		}
		out := decodeList(t, body)
		if out.Files == nil || len(out.Files) != 0 {
			t.Fatalf("files=%v, want empty non-null array", out.Files)
		}
		if !bytes.Contains(body, []byte(`"files":[]`)) {
			t.Fatalf("body %s must contain empty files array", body)
		}
	})

	t.Run("InvalidParams", func(t *testing.T) {
		for _, qs := range []string{
			"",                 // missing level
			"?level=",          // empty level
			"?level=abc",       // non-numeric level
			"?level=10",        // out of range
			"?level=-1",        // negative
			"?level=0&seek=x",  // bad seek
			"?level=0&seek=12", // seek not 16 hex chars
		} {
			resp, body := httpGet(t, url+"/v1/feeds/db0/ltx"+qs)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("qs=%q status=%d body=%s, want 400", qs, resp.StatusCode, body)
			}
			if msg := errorBody(t, body); msg == "" {
				t.Fatalf("qs=%q: empty error message", qs)
			}
		}
	})
}

func TestServer_List_Truncated(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 1, []byte("aa"))
	writeLTX(t, root, 0, 2, 2, []byte("bb"))
	writeLTX(t, root, 0, 3, 3, []byte("cc"))

	config := newConfig(noneFeed("db0", root))
	config.MaxListEntries = 2
	_, url := startServer(t, config)

	resp, body := httpGet(t, url+"/v1/feeds/db0/ltx?level=0")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	out := decodeList(t, body)
	if !out.Truncated {
		t.Fatal("expected truncated=true")
	}
	if len(out.Files) != 2 {
		t.Fatalf("got %d files, want 2", len(out.Files))
	}
	if out.Files[0].MinTXID != "0000000000000001" || out.Files[1].MinTXID != "0000000000000002" {
		t.Fatalf("unexpected files: %+v", out.Files)
	}
}

func TestServer_File(t *testing.T) {
	root := t.TempDir()
	payload := make([]byte, 100)
	for i := range payload {
		payload[i] = byte(i)
	}
	data := writeLTX(t, root, 0, 2, 3, payload)
	size := int64(len(data))

	_, url := startServer(t, newConfig(noneFeed("db0", root)))
	feedID := metaFeedID(t, url, "db0")
	fileURL := url + "/v1/feeds/db0/ltx/0/0000000000000002-0000000000000003.ltx"
	wantETag := fmt.Sprintf(`"0-0000000000000002-0000000000000003-%d"`, size)

	t.Run("Full", func(t *testing.T) {
		resp, body := httpGet(t, fileURL)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d", resp.StatusCode)
		}
		if !bytes.Equal(body, data) {
			t.Fatalf("body mismatch: got %d bytes, want %d", len(body), len(data))
		}
		if got := resp.Header.Get("ETag"); got != wantETag {
			t.Fatalf("etag=%q, want %q", got, wantETag)
		}
		if got := resp.Header.Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
			t.Fatalf("cache-control=%q", got)
		}
		if got := resp.Header.Get("Accept-Ranges"); got != "bytes" {
			t.Fatalf("accept-ranges=%q", got)
		}
		if got := resp.Header.Get("Litestream-Feed-Id"); got != feedID {
			t.Fatalf("feed id header=%q", got)
		}
		if got := resp.Header.Get("Content-Type"); got != "application/octet-stream" {
			t.Fatalf("content-type=%q", got)
		}
	})

	t.Run("Range", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": "bytes=10-19"})
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("status=%d, want 206", resp.StatusCode)
		}
		if !bytes.Equal(body, data[10:20]) {
			t.Fatalf("range body mismatch: %v", body)
		}
		if got, want := resp.Header.Get("Content-Range"), fmt.Sprintf("bytes 10-19/%d", size); got != want {
			t.Fatalf("content-range=%q, want %q", got, want)
		}
	})

	t.Run("OpenEndedRange", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": "bytes=50-"})
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("status=%d, want 206", resp.StatusCode)
		}
		if !bytes.Equal(body, data[50:]) {
			t.Fatal("open-ended range body mismatch")
		}
	})

	t.Run("SuffixRange", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": "bytes=-7"})
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("status=%d, want 206", resp.StatusCode)
		}
		if !bytes.Equal(body, data[size-7:]) {
			t.Fatal("suffix range body mismatch")
		}
		if got, want := resp.Header.Get("Content-Range"), fmt.Sprintf("bytes %d-%d/%d", size-7, size-1, size); got != want {
			t.Fatalf("content-range=%q, want %q", got, want)
		}
	})

	t.Run("ClampedEndRange", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": fmt.Sprintf("bytes=10-%d", size+100)})
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("status=%d, want 206", resp.StatusCode)
		}
		if !bytes.Equal(body, data[10:]) {
			t.Fatal("clamped range body mismatch")
		}
	})

	t.Run("UnsatisfiableRange", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": fmt.Sprintf("bytes=%d-", size)})
		if resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
			t.Fatalf("status=%d body=%s, want 416", resp.StatusCode, body)
		}
		if got, want := resp.Header.Get("Content-Range"), fmt.Sprintf("bytes */%d", size); got != want {
			t.Fatalf("content-range=%q, want %q", got, want)
		}
	})

	t.Run("MultipartRangeRejected", func(t *testing.T) {
		resp, _ := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": "bytes=0-1,3-4"})
		if resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
			t.Fatalf("status=%d, want 416", resp.StatusCode)
		}
	})

	t.Run("MalformedRangeIgnored", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"Range": "bytes=abc"})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d, want 200 for ignored malformed range", resp.StatusCode)
		}
		if !bytes.Equal(body, data) {
			t.Fatal("body mismatch")
		}
	})

	t.Run("ETagMatch304", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"If-None-Match": wantETag})
		if resp.StatusCode != http.StatusNotModified {
			t.Fatalf("status=%d, want 304", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Fatalf("304 body must be empty, got %d bytes", len(body))
		}
		if got := resp.Header.Get("Litestream-Feed-Id"); got != feedID {
			t.Fatalf("feed id header=%q", got)
		}
	})

	t.Run("ETagMismatch200", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodGet, fileURL, map[string]string{"If-None-Match": `"other"`})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d, want 200", resp.StatusCode)
		}
		if !bytes.Equal(body, data) {
			t.Fatal("body mismatch")
		}
	})

	t.Run("Head", func(t *testing.T) {
		resp, body := doRequest(t, http.MethodHead, fileURL, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Fatalf("HEAD body must be empty, got %d bytes", len(body))
		}
		if got := resp.Header.Get("Content-Length"); got != fmt.Sprint(size) {
			t.Fatalf("content-length=%q, want %d", got, size)
		}
	})

	t.Run("Missing404", func(t *testing.T) {
		resp, body := httpGet(t, url+"/v1/feeds/db0/ltx/0/0000000000000005-0000000000000006.ltx")
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status=%d body=%s, want 404", resp.StatusCode, body)
		}
	})

	t.Run("BadFilename404", func(t *testing.T) {
		for _, name := range []string{
			"foo.ltx",
			"1-2.ltx", // not 16-hex
			"0000000000000002-0000000000000003.LTX",
			"0000000000000002-0000000000000003.ltx.tmp",
			"0000000000000002-0000000000000003",
			"000000000000000g-0000000000000003.ltx",
			"feed-id",
		} {
			resp, _ := httpGet(t, url+"/v1/feeds/db0/ltx/0/"+name)
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("name=%q status=%d, want 404", name, resp.StatusCode)
			}
		}
	})

	t.Run("BadLevel404", func(t *testing.T) {
		for _, level := range []string{"a", "10", "-1", "01", "+0", ""} {
			resp, _ := httpGet(t, url+"/v1/feeds/db0/ltx/"+level+"/0000000000000002-0000000000000003.ltx")
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("level=%q status=%d, want 404", level, resp.StatusCode)
			}
		}
	})
}
