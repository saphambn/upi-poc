package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// Agents on other hosts report paths that do not exist where ctl runs; their logs must be downloaded.
func TestCollectAgentLogsDownloadsRemoteLogs(t *testing.T) {
	served := map[string]string{"/runs/r1-ag-han.ndjson.gz": "han-bytes", "/runs/r1-ag-hl.ndjson.gz": "hl-bytes"}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := served[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	dest := t.TempDir()
	got, err := collectAgentLogs(
		[]string{srv.URL, srv.URL + "/", srv.URL},
		[]string{"/runs/r1-ag-han.ndjson.gz", "", "/runs/r1-ag-hl.ndjson.gz"},
		dest,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 local logs, got %v", got)
	}
	for i, want := range []string{"han-bytes", "hl-bytes"} {
		if filepath.Dir(got[i]) != dest {
			t.Fatalf("log %d not in bundle dir: %s", i, got[i])
		}
		b, err := os.ReadFile(got[i])
		if err != nil || string(b) != want {
			t.Fatalf("log %d: got %q, %v", i, b, err)
		}
	}
}

func TestCollectAgentLogsFallsBackToLocalFile(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler()) // older agent without GET /runs
	defer srv.Close()

	local := filepath.Join(t.TempDir(), "r1-ag-sg.ndjson.gz")
	if err := os.WriteFile(local, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := collectAgentLogs([]string{srv.URL}, []string{local}, t.TempDir())
	if err != nil || len(got) != 1 || got[0] != local {
		t.Fatalf("want fallback to %s, got %v, %v", local, got, err)
	}

	if _, err := collectAgentLogs([]string{srv.URL}, []string{"/nonexistent/r1-ag-han.ndjson.gz"}, t.TempDir()); err == nil {
		t.Fatal("missing remote and local log must be an error")
	}
}
