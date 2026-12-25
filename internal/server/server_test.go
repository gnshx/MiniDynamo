package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gnshx/MiniDynamo/internal/cluster"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func TestHTTPAPIAndMetrics(t *testing.T) {
	p := freePort(t)
	node, err := cluster.NewNode(cluster.Config{
		NodeID:    "node-1",
		RaftAddr:  fmt.Sprintf("127.0.0.1:%d", p),
		HTTPAddr:  "http://127.0.0.1:8081",
		DataDir:   t.TempDir(),
		Bootstrap: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Shutdown()
	if _, err := node.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}

	srv := New(node)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// PUT
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/kv/user-101", bytes.NewBufferString(`{"value":"Ganesh"}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status=%v err=%v", resp, err)
	}
	resp.Body.Close()

	// Strong GET
	resp, err = http.Get(ts.URL + "/v1/kv/user-101")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status=%v err=%v", resp, err)
	}
	if resp.Header.Get("X-Read-Consistency") != "strong" {
		t.Fatalf("expected strong read header, got %q", resp.Header.Get("X-Read-Consistency"))
	}
	var got map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&got)
	resp.Body.Close()
	if got["value"] != "Ganesh" || got["stale"] != false {
		t.Fatalf("unexpected GET payload: %+v", got)
	}

	// Stale GET
	resp, err = http.Get(ts.URL + "/v1/kv/user-101?stale=true")
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Read-Consistency") != "stale" {
		t.Fatalf("stale GET failed: %v %v", resp, err)
	}
	resp.Body.Close()

	// DELETE
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/v1/kv/user-101", nil)
	resp, err = http.DefaultClient.Do(delReq)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE failed: %v %v", resp, err)
	}
	resp.Body.Close()

	// Metrics & Status
	resp, err = http.Get(ts.URL + "/metrics")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics failed: %v %v", resp, err)
	}
	buf := new(bytes.Buffer)
	_, _ = buf.ReadFrom(resp.Body)
	resp.Body.Close()
	if !strings.Contains(buf.String(), "minidynamo_is_leader") {
		t.Fatalf("missing prometheus metric in:\n%s", buf.String())
	}

	// Invalid batch with empty key MUST return HTTP 400 and leave cluster healthy.
	badResp, err := http.Post(ts.URL+"/v1/batch", "application/json", bytes.NewBufferString(`{"ops":[{"op":"put","key":"","value":"test"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 for invalid batch, got %d", badResp.StatusCode)
	}
	readyResp, err := http.Get(ts.URL + "/readyz")
	if err != nil || readyResp.StatusCode != http.StatusOK {
		t.Fatalf("expected node still ready after invalid batch: %v %v", readyResp, err)
	}
	readyResp.Body.Close()
}
