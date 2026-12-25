package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gnshx/MiniDynamo/internal/cluster"
	"github.com/gnshx/MiniDynamo/internal/server"
	"github.com/gnshx/MiniDynamo/internal/storage"
)

func parsePeers(raw string) []cluster.Peer {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var out []cluster.Peer
	for _, entry := range strings.Split(raw, ",") {
		// Format: id=raftAddr=httpURL
		parts := strings.Split(strings.TrimSpace(entry), "=")
		if len(parts) == 3 {
			out = append(out, cluster.Peer{ID: parts[0], RaftAddr: parts[1], HTTPAddr: parts[2]})
		}
	}
	return out
}

func main() {
	nodeID := flag.String("id", "node-1", "Unique node ID")
	raftAddr := flag.String("raft-addr", "127.0.0.1:7001", "Raft TCP bind address")
	httpAddr := flag.String("http-addr", "127.0.0.1:8081", "HTTP listen address")
	advertiseHTTP := flag.String("advertise-http", "", "Public HTTP base URL (default http://<http-addr>)")
	dataDir := flag.String("data-dir", "./data/node-1", "Persistent storage directory")
	bootstrap := flag.Bool("bootstrap", false, "Bootstrap initial Raft cluster")
	peersRaw := flag.String("peers", "", "Comma-separated peers as id=raftAddr=httpURL")
	durability := flag.String("durability", "sync", "Storage durability mode: sync | async | none")
	memtableMB := flag.Int64("memtable-mb", 4, "MemTable flush threshold in MiB")
	flag.Parse()

	pubHTTP := *advertiseHTTP
	if pubHTTP == "" {
		pubHTTP = "http://" + *httpAddr
	}
	node, err := cluster.NewNode(cluster.Config{
		NodeID:           *nodeID,
		RaftAddr:         *raftAddr,
		HTTPAddr:         pubHTTP,
		DataDir:          *dataDir,
		Bootstrap:        *bootstrap,
		Peers:            parsePeers(*peersRaw),
		Durability:       storage.DurabilityMode(*durability),
		MemTableMaxBytes: *memtableMB * 1024 * 1024,
	})
	if err != nil {
		log.Fatalf("failed to start node: %v", err)
	}

	srv := server.New(node)
	httpSrv := &http.Server{
		Addr:         *httpAddr,
		Handler:      srv.Handler(),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("MiniDynamo %s listening HTTP=%s Raft=%s durability=%s", *nodeID, *httpAddr, *raftAddr, *durability)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Printf("Shutting down %s...", *nodeID)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	if err := node.Shutdown(); err != nil {
		log.Printf("node shutdown warning: %v", err)
	}
}
