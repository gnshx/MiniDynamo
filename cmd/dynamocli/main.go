package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8081", "MiniDynamo HTTP endpoint")
	stale := flag.Bool("stale", false, "Allow potentially stale follower-local GET")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: dynamocli [flags] <put k v | get k | delete k | status>")
		os.Exit(2)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	base := strings.TrimRight(*addr, "/")

	var (
		req *http.Request
		err error
	)
	switch args[0] {
	case "put":
		if len(args) != 3 {
			fmt.Fprintln(os.Stderr, "usage: dynamocli put <key> <value>")
			os.Exit(2)
		}
		body, _ := json.Marshal(map[string]string{"value": args[2]})
		req, err = http.NewRequest(http.MethodPut, base+"/v1/kv/"+args[1], bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	case "get":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: dynamocli get <key>")
			os.Exit(2)
		}
		u := base + "/v1/kv/" + args[1]
		if *stale {
			u += "?stale=true"
		}
		req, err = http.NewRequest(http.MethodGet, u, nil)
	case "delete":
		if len(args) != 2 {
			fmt.Fprintln(os.Stderr, "usage: dynamocli delete <key>")
			os.Exit(2)
		}
		req, err = http.NewRequest(http.MethodDelete, base+"/v1/kv/"+args[1], nil)
	case "status":
		req, err = http.NewRequest(http.MethodGet, base+"/v1/cluster/status", nil)
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", args[0])
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	fmt.Print(string(out))
	if resp.StatusCode >= 400 {
		os.Exit(1)
	}
}
