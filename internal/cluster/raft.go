package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/gnshx/MiniDynamo/internal/storage"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

var (
	ErrNotLeader = errors.New("node is not the Raft leader")
	ErrNoLeader  = errors.New("no Raft leader elected")
)

// Peer describes a cluster member's Raft and HTTP endpoints.
type Peer struct {
	ID       string `json:"id"`
	RaftAddr string `json:"raft_addr"`
	HTTPAddr string `json:"http_addr"`
}

// Config configures one MiniDynamo Raft node backed by the custom LSM-tree Engine.
type Config struct {
	NodeID            string
	RaftAddr          string
	HTTPAddr          string
	DataDir           string
	Bootstrap         bool
	Peers             []Peer
	Durability        storage.DurabilityMode
	MemTableMaxBytes  int64
	ApplyTimeout      time.Duration
	HeartbeatTimeout  time.Duration
	ElectionTimeout   time.Duration
	CommitTimeout     time.Duration
	LeaderLeaseTimout time.Duration
}

// Status reports node role, leadership, and storage statistics.
type Status struct {
	NodeID         string        `json:"node_id"`
	State          string        `json:"state"`
	LeaderRaftAddr string        `json:"leader_raft_addr"`
	LeaderHTTPAddr string        `json:"leader_http_addr"`
	LeaderID       string        `json:"leader_id"`
	AppliedIndex   uint64        `json:"applied_index"`
	LastIndex      uint64        `json:"last_index"`
	FSMHealthy     bool          `json:"fsm_healthy"`
	FSMError       string        `json:"fsm_error,omitempty"`
	Peers          []Peer        `json:"peers"`
	Storage        storage.Stats `json:"storage"`
}

// Node wraps a HashiCorp Raft instance, BoltDB log store, FSM, and custom LSM Engine.
type Node struct {
	cfg      Config
	engine   *storage.Engine
	fsm      *FSM
	raft     *raft.Raft
	logStore *raftboltdb.BoltStore
	trans    *raft.NetworkTransport

	mu        sync.RWMutex
	peerHTTPs map[string]string
}

// NewNode opens the custom LSM engine, initializes Raft storage, and joins/bootstraps the cluster.
func NewNode(cfg Config) (*Node, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("node_id is required")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("data_dir is required")
	}
	if cfg.Durability == "" {
		cfg.Durability = storage.DurabilitySync
	}
	if cfg.ApplyTimeout <= 0 {
		cfg.ApplyTimeout = 5 * time.Second
	}

	storageDir := filepath.Join(cfg.DataDir, "lsm")
	raftDir := filepath.Join(cfg.DataDir, "raft")
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		return nil, err
	}

	eng, err := storage.Open(storage.Config{
		Dir:              storageDir,
		Durability:       cfg.Durability,
		MemTableMaxBytes: cfg.MemTableMaxBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("open storage engine: %w", err)
	}

	fsm, err := NewFSM(eng, raftDir)
	if err != nil {
		_ = eng.Close()
		return nil, fmt.Errorf("create fsm: %w", err)
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = hclog.New(&hclog.LoggerOptions{
		Name:   "raft-" + cfg.NodeID,
		Level:  hclog.Warn,
		Output: os.Stderr,
	})
	if cfg.HeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.CommitTimeout > 0 {
		rc.CommitTimeout = cfg.CommitTimeout
	}
	if cfg.LeaderLeaseTimout > 0 {
		rc.LeaderLeaseTimeout = cfg.LeaderLeaseTimout
	}

	addr, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
	if err != nil {
		_ = eng.Close()
		return nil, fmt.Errorf("resolve raft addr: %w", err)
	}
	trans, err := raft.NewTCPTransport(cfg.RaftAddr, addr, 5, 10*time.Second, os.Stderr)
	if err != nil {
		_ = eng.Close()
		return nil, fmt.Errorf("create tcp transport: %w", err)
	}

	boltStore, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "raft.db"))
	if err != nil {
		_ = trans.Close()
		_ = eng.Close()
		return nil, fmt.Errorf("open raft bolt store: %w", err)
	}

	snaps, err := raft.NewFileSnapshotStore(raftDir, 3, os.Stderr)
	if err != nil {
		_ = boltStore.Close()
		_ = trans.Close()
		_ = eng.Close()
		return nil, fmt.Errorf("create snapshot store: %w", err)
	}

	r, err := raft.NewRaft(rc, fsm, boltStore, boltStore, snaps, trans)
	if err != nil {
		_ = boltStore.Close()
		_ = trans.Close()
		_ = eng.Close()
		return nil, fmt.Errorf("start raft: %w", err)
	}

	peerHTTPs := make(map[string]string)
	peerHTTPs[cfg.NodeID] = cfg.HTTPAddr
	for _, p := range cfg.Peers {
		peerHTTPs[p.ID] = p.HTTPAddr
	}

	if cfg.Bootstrap {
		hasState, err := raft.HasExistingState(boltStore, boltStore, snaps)
		if err != nil {
			_ = r.Shutdown().Error()
			_ = boltStore.Close()
			_ = trans.Close()
			_ = eng.Close()
			return nil, err
		}
		if !hasState {
			servers := make([]raft.Server, 0, max(1, len(cfg.Peers)))
			if len(cfg.Peers) == 0 {
				servers = append(servers, raft.Server{
					ID:      raft.ServerID(cfg.NodeID),
					Address: trans.LocalAddr(),
				})
			} else {
				for _, p := range cfg.Peers {
					servers = append(servers, raft.Server{
						ID:      raft.ServerID(p.ID),
						Address: raft.ServerAddress(p.RaftAddr),
					})
				}
			}
			f := r.BootstrapCluster(raft.Configuration{Servers: servers})
			if err := f.Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
				_ = r.Shutdown().Error()
				_ = boltStore.Close()
				_ = trans.Close()
				_ = eng.Close()
				return nil, err
			}
		}
	}

	return &Node{
		cfg:       cfg,
		engine:    eng,
		fsm:       fsm,
		raft:      r,
		logStore:  boltStore,
		trans:     trans,
		peerHTTPs: peerHTTPs,
	}, nil
}

// NodeID returns this node's configured ID.
func (n *Node) NodeID() string { return n.cfg.NodeID }

// IsLeader returns true if this node believes it is the current Raft leader.
func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// LeaderHTTPAddr returns the HTTP base URL of the known leader, or "" if unknown.
func (n *Node) LeaderHTTPAddr() string {
	_, id := n.raft.LeaderWithID()
	if id == "" {
		return ""
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.peerHTTPs[string(id)]
}

// WaitForLeader blocks until a leader is elected or timeout elapses.
func (n *Node) WaitForLeader(timeout time.Duration) (raft.ServerID, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		addr, id := n.raft.LeaderWithID()
		if addr != "" && id != "" {
			return id, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return "", ErrNoLeader
}

func (n *Node) apply(cmd Command) (ApplyResult, error) {
	if err := ValidateCommand(cmd); err != nil {
		return ApplyResult{}, err
	}
	if n.raft.State() != raft.Leader {
		return ApplyResult{}, ErrNotLeader
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return ApplyResult{}, err
	}
	fut := n.raft.Apply(raw, n.cfg.ApplyTimeout)
	if err := fut.Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return ApplyResult{}, ErrNotLeader
		}
		return ApplyResult{}, err
	}
	res, ok := fut.Response().(ApplyResult)
	if !ok {
		return ApplyResult{}, fmt.Errorf("unexpected FSM response type %T", fut.Response())
	}
	return res, res.Err
}

// Put writes (key, value) through Raft consensus.
func (n *Node) Put(key, value string) (uint64, error) {
	res, err := n.apply(Command{Type: CmdPut, Key: key, Value: value})
	return res.Seq, err
}

// Delete replicates a tombstone for key through Raft consensus.
func (n *Node) Delete(key string) (uint64, error) {
	res, err := n.apply(Command{Type: CmdDelete, Key: key})
	return res.Seq, err
}

// Batch applies multiple mutations atomically in a single Raft log entry.
func (n *Node) Batch(ops []BatchItem) (uint64, error) {
	res, err := n.apply(Command{Type: CmdBatch, Ops: ops})
	return res.Seq, err
}

// GetStrong reads key through the replicated Raft FSM (linearizable).
func (n *Node) GetStrong(key string) (string, uint64, bool, error) {
	res, err := n.apply(Command{Type: CmdGet, Key: key})
	if err != nil {
		return "", 0, false, err
	}
	return res.Value, res.Seq, res.Found, nil
}

// GetLocal reads key directly from the local storage engine (potentially stale!).
func (n *Node) GetLocal(key string) (string, uint64, bool, error) {
	val, seq, err := n.engine.Get([]byte(key))
	if errors.Is(err, storage.ErrNotFound) {
		return "", 0, false, nil
	}
	if err != nil {
		return "", 0, false, err
	}
	return string(val), seq, true, nil
}

// SnapshotNow triggers an immediate Raft snapshot of the FSM state.
func (n *Node) SnapshotNow() error {
	return n.raft.Snapshot().Error()
}

// Status returns node role, leader metadata, Raft indices, FSM health, and LSM storage stats.
func (n *Node) Status() Status {
	addr, id := n.raft.LeaderWithID()
	healthy, herr := n.fsm.Healthy()
	herrStr := ""
	if herr != nil {
		herrStr = herr.Error()
	}
	return Status{
		NodeID:         n.cfg.NodeID,
		State:          n.raft.State().String(),
		LeaderRaftAddr: string(addr),
		LeaderHTTPAddr: n.LeaderHTTPAddr(),
		LeaderID:       string(id),
		AppliedIndex:   n.fsm.AppliedIndex(),
		LastIndex:      n.raft.LastIndex(),
		FSMHealthy:     healthy,
		FSMError:       herrStr,
		Peers:          n.cfg.Peers,
		Storage:        n.engine.Stats(),
	}
}

// Shutdown cleanly stops Raft, closes BoltDB, TCP transport, and the custom LSM engine.
func (n *Node) Shutdown() error {
	var firstErr error
	if err := n.raft.Shutdown().Error(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := n.logStore.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := n.trans.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := n.engine.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
