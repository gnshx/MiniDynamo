package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/gnshx/MiniDynamo/internal/cluster"
	"github.com/gnshx/MiniDynamo/internal/storage"
)

type BenchResult struct {
	Config    string  `json:"config"`
	Workload  string  `json:"workload"`
	Ops       int     `json:"ops"`
	ValueSize int     `json:"value_size_bytes"`
	WallMS    float64 `json:"wall_ms"`
	OpsPerSec float64 `json:"ops_per_sec"`
	P50US     float64 `json:"p50_us"`
	P95US     float64 `json:"p95_us"`
	P99US     float64 `json:"p99_us"`
}

type BenchReport struct {
	Timestamp string        `json:"timestamp"`
	GOOS      string        `json:"goos"`
	GOARCH    string        `json:"goarch"`
	NumCPU    int           `json:"num_cpu"`
	GoVersion string        `json:"go_version"`
	Seed      int64         `json:"seed"`
	Results   []BenchResult `json:"results"`
}

func percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	sort.Float64s(vals)
	idx := int(p * float64(len(vals)-1))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(vals) {
		idx = len(vals) - 1
	}
	return vals[idx]
}

func runStorageBench(name, workload string, cfg storage.Config, ops, valSize int, seed int64) (BenchResult, error) {
	eng, err := storage.Open(cfg)
	if err != nil {
		return BenchResult{}, err
	}
	defer eng.Close()

	val := make([]byte, valSize)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	// Preload keys for read workloads.
	if workload == "all_reads" || workload == "read_95" {
		for i := 0; i < ops; i++ {
			k := []byte(fmt.Sprintf("k-%06d", i))
			if _, err := eng.Put(k, val); err != nil {
				return BenchResult{}, err
			}
		}
		if cfg.Durability != storage.DurabilityNone {
			_ = eng.Flush()
		}
	}

	rng := rand.New(rand.NewSource(seed))
	lats := make([]float64, 0, ops)
	start := time.Now()
	for i := 0; i < ops; i++ {
		t0 := time.Now()
		switch workload {
		case "seq_writes":
			_, err = eng.Put([]byte(fmt.Sprintf("k-%06d", i)), val)
		case "random_50_50":
			k := []byte(fmt.Sprintf("k-%06d", rng.Intn(ops)))
			if rng.Intn(2) == 0 {
				_, err = eng.Put(k, val)
			} else {
				_, _, err = eng.Get(k)
				if err == storage.ErrNotFound {
					err = nil
				}
			}
		case "read_95":
			k := []byte(fmt.Sprintf("k-%06d", rng.Intn(ops)))
			if rng.Intn(100) < 5 {
				_, err = eng.Put(k, val)
			} else {
				_, _, err = eng.Get(k)
			}
		case "all_reads":
			_, _, err = eng.Get([]byte(fmt.Sprintf("k-%06d", rng.Intn(ops))))
		}
		if err != nil {
			return BenchResult{}, err
		}
		lats = append(lats, float64(time.Since(t0).Microseconds()))
	}
	wall := time.Since(start)
	return BenchResult{
		Config:    name,
		Workload:  workload,
		Ops:       ops,
		ValueSize: valSize,
		WallMS:    float64(wall.Microseconds()) / 1000.0,
		OpsPerSec: float64(ops) / wall.Seconds(),
		P50US:     percentile(lats, 0.50),
		P95US:     percentile(lats, 0.95),
		P99US:     percentile(lats, 0.99),
	}, nil
}

func freePort() int {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func runRaftBench(dir string, ops, valSize int, seed int64) (BenchResult, error) {
	peers := make([]cluster.Peer, 3)
	for i := 0; i < 3; i++ {
		peers[i] = cluster.Peer{
			ID:       fmt.Sprintf("n%d", i+1),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", freePort()),
			HTTPAddr: fmt.Sprintf("http://127.0.0.1:%d", freePort()),
		}
	}
	nodes := make([]*cluster.Node, 3)
	for i := 0; i < 3; i++ {
		n, err := cluster.NewNode(cluster.Config{
			NodeID:            peers[i].ID,
			RaftAddr:          peers[i].RaftAddr,
			HTTPAddr:          peers[i].HTTPAddr,
			DataDir:           filepath.Join(dir, peers[i].ID),
			Bootstrap:         i == 0,
			Peers:             peers,
			Durability:        storage.DurabilitySync,
			HeartbeatTimeout:  150 * time.Millisecond,
			ElectionTimeout:   150 * time.Millisecond,
			CommitTimeout:     10 * time.Millisecond,
			LeaderLeaseTimout: 100 * time.Millisecond,
		})
		if err != nil {
			return BenchResult{}, err
		}
		nodes[i] = n
	}
	defer func() {
		for _, n := range nodes {
			_ = n.Shutdown()
		}
	}()

	var leader *cluster.Node
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leader == nil {
		for _, n := range nodes {
			if n.IsLeader() {
				leader = n
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader == nil {
		return BenchResult{}, fmt.Errorf("no Raft leader elected")
	}

	val := string(make([]byte, valSize))
	rng := rand.New(rand.NewSource(seed))
	lats := make([]float64, 0, ops)
	start := time.Now()
	for i := 0; i < ops; i++ {
		k := fmt.Sprintf("k-%06d", rng.Intn(ops))
		t0 := time.Now()
		var err error
		if rng.Intn(2) == 0 {
			_, err = leader.Put(k, val)
		} else {
			_, _, _, err = leader.GetStrong(k)
		}
		if err != nil {
			return BenchResult{}, err
		}
		lats = append(lats, float64(time.Since(t0).Microseconds()))
	}
	wall := time.Since(start)
	return BenchResult{
		Config:    "raft_3node_sync",
		Workload:  "random_50_50",
		Ops:       ops,
		ValueSize: valSize,
		WallMS:    float64(wall.Microseconds()) / 1000.0,
		OpsPerSec: float64(ops) / wall.Seconds(),
		P50US:     percentile(lats, 0.50),
		P95US:     percentile(lats, 0.95),
		P99US:     percentile(lats, 0.99),
	}, nil
}

func main() {
	ops := flag.Int("ops", 500, "Operations per workload")
	raftOps := flag.Int("raft-ops", 200, "Operations for 3-node Raft benchmark")
	valSize := flag.Int("val-size", 128, "Value size in bytes")
	seed := flag.Int64("seed", 42, "PRNG seed")
	outPath := flag.String("output", "benchmarks/results.json", "Output JSON path")
	flag.Parse()

	base, err := os.MkdirTemp("", "minidynamo-bench-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(base)

	var results []BenchResult
	configs := []struct {
		name string
		cfg  storage.Config
	}{
		{"in_memory_map", storage.Config{Durability: storage.DurabilityNone}},
		{"wal_async", storage.Config{Dir: filepath.Join(base, "wal_async"), Durability: storage.DurabilityAsync, MemTableMaxBytes: 64 * 1024 * 1024}},
		{"wal_sync", storage.Config{Dir: filepath.Join(base, "wal_sync"), Durability: storage.DurabilitySync, MemTableMaxBytes: 64 * 1024 * 1024}},
		{"lsm_sync", storage.Config{Dir: filepath.Join(base, "lsm_sync"), Durability: storage.DurabilitySync, MemTableMaxBytes: 16 * 1024, BlockSize: 2048, CompactionThreshold: 4}},
	}
	workloads := []string{"seq_writes", "random_50_50", "read_95", "all_reads"}
	for wi, wl := range workloads {
		for ci, c := range configs {
			cc := c.cfg
			if cc.Dir != "" {
				cc.Dir = filepath.Join(base, fmt.Sprintf("%s_%d_%d", c.name, wi, ci))
			}
			res, err := runStorageBench(c.name, wl, cc, *ops, *valSize, *seed)
			if err != nil {
				panic(err)
			}
			results = append(results, res)
			fmt.Printf("%-16s | %-13s | %9.1f ops/s | p50=%7.1fus | p95=%7.1fus | p99=%7.1fus\n",
				res.Config, res.Workload, res.OpsPerSec, res.P50US, res.P95US, res.P99US)
		}
	}

	raftRes, err := runRaftBench(filepath.Join(base, "raft3"), *raftOps, *valSize, *seed)
	if err != nil {
		panic(err)
	}
	results = append(results, raftRes)
	fmt.Printf("%-16s | %-13s | %9.1f ops/s | p50=%7.1fus | p95=%7.1fus | p99=%7.1fus\n",
		raftRes.Config, raftRes.Workload, raftRes.OpsPerSec, raftRes.P50US, raftRes.P95US, raftRes.P99US)

	report := BenchReport{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		NumCPU:    runtime.NumCPU(),
		GoVersion: runtime.Version(),
		Seed:      *seed,
		Results:   results,
	}
	_ = os.MkdirAll(filepath.Dir(*outPath), 0o755)
	b, _ := json.MarshalIndent(report, "", "  ")
	if err := os.WriteFile(*outPath, b, 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("Saved raw benchmark report to %s\n", *outPath)
}
