package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/gnshx/MiniDynamo/internal/cluster"
	"github.com/gnshx/MiniDynamo/internal/storage"
)

// Server exposes MiniDynamo's HTTP REST API, leader redirects, probes, and Prometheus metrics.
type Server struct {
	node      *cluster.Node
	mux       *http.ServeMux
	putsTotal atomic.Uint64
	getsTotal atomic.Uint64
	delsTotal atomic.Uint64
	errsTotal atomic.Uint64
}

// New creates a configured HTTP server wrapping node.
func New(node *cluster.Node) *Server {
	s := &Server{node: node, mux: http.NewServeMux()}
	s.mux.HandleFunc("/healthz", s.handleHealthz)
	s.mux.HandleFunc("/readyz", s.handleReadyz)
	s.mux.HandleFunc("/metrics", s.handleMetrics)
	s.mux.HandleFunc("/v1/cluster/status", s.handleStatus)
	s.mux.HandleFunc("/v1/batch", s.handleBatch)
	s.mux.HandleFunc("/v1/kv/", s.handleKV)
	return s
}

// Handler returns the http.Handler for testing or http.Server.
func (s *Server) Handler() http.Handler { return s.mux }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) redirectOrErr(w http.ResponseWriter, r *http.Request) {
	leaderHTTP := s.node.LeaderHTTPAddr()
	if leaderHTTP == "" {
		s.errsTotal.Add(1)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "no leader elected"})
		return
	}
	target := strings.TrimRight(leaderHTTP, "/") + r.URL.RequestURI()
	w.Header().Set("X-Leader-Addr", leaderHTTP)
	http.Redirect(w, r, target, http.StatusTemporaryRedirect)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "node_id": s.node.NodeID()})
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	st := s.node.Status()
	if !st.FSMHealthy {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "state": st.State, "fsm_error": st.FSMError})
		return
	}
	if st.LeaderID == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ready": false, "state": st.State})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ready": true, "state": st.State, "leader_id": st.LeaderID, "fsm_healthy": true})
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.node.Status())
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	st := s.node.Status()
	isLeader := 0
	if st.State == "Leader" {
		isLeader = 1
	}
	fsmHealthy := 0
	if st.FSMHealthy {
		fsmHealthy = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprintf(w,
		"minidynamo_is_leader{node=%q} %d\n"+
			"minidynamo_fsm_healthy{node=%q} %d\n"+
			"minidynamo_raft_applied_index{node=%q} %d\n"+
			"minidynamo_raft_last_index{node=%q} %d\n"+
			"minidynamo_storage_wal_bytes{node=%q} %d\n"+
			"minidynamo_storage_memtable_bytes{node=%q} %d\n"+
			"minidynamo_storage_sstable_count{node=%q} %d\n"+
			"minidynamo_storage_flush_total{node=%q} %d\n"+
			"minidynamo_storage_compaction_total{node=%q} %d\n"+
			"minidynamo_http_puts_total{node=%q} %d\n"+
			"minidynamo_http_gets_total{node=%q} %d\n"+
			"minidynamo_http_deletes_total{node=%q} %d\n"+
			"minidynamo_http_errors_total{node=%q} %d\n",
		st.NodeID, isLeader,
		st.NodeID, fsmHealthy,
		st.NodeID, st.AppliedIndex,
		st.NodeID, st.LastIndex,
		st.NodeID, st.Storage.WALBytes,
		st.NodeID, st.Storage.MemTableBytes,
		st.NodeID, st.Storage.SSTableCount,
		st.NodeID, st.Storage.FlushCount,
		st.NodeID, st.Storage.CompactionCount,
		st.NodeID, s.putsTotal.Load(),
		st.NodeID, s.getsTotal.Load(),
		st.NodeID, s.delsTotal.Load(),
		st.NodeID, s.errsTotal.Load(),
	)
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key cannot be empty"})
		return
	}
	if len(key) > storage.DefaultMaxKeySize {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key exceeds maximum size"})
		return
	}

	switch r.Method {
	case http.MethodPut:
		var body struct {
			Value string `json:"value"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, int64(storage.DefaultMaxValueSize+4096))
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			s.errsTotal.Add(1)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		seq, err := s.node.Put(key, body.Value)
		if errors.Is(err, cluster.ErrNotLeader) || errors.Is(err, cluster.ErrNoLeader) {
			s.redirectOrErr(w, r)
			return
		}
		if err != nil {
			s.errsTotal.Add(1)
			if errors.Is(err, cluster.ErrInvalidInput) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.putsTotal.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"key":     key,
			"version": seq,
			"node_id": s.node.NodeID(),
		})

	case http.MethodGet:
		stale := r.URL.Query().Get("stale") == "true"
		var (
			val   string
			seq   uint64
			found bool
			err   error
		)
		if stale {
			w.Header().Set("X-Read-Consistency", "stale")
			val, seq, found, err = s.node.GetLocal(key)
		} else {
			w.Header().Set("X-Read-Consistency", "strong")
			val, seq, found, err = s.node.GetStrong(key)
			if errors.Is(err, cluster.ErrNotLeader) || errors.Is(err, cluster.ErrNoLeader) {
				s.redirectOrErr(w, r)
				return
			}
		}
		if err != nil {
			s.errsTotal.Add(1)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.getsTotal.Add(1)
		if !found {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "key not found", "key": key, "stale": stale})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"key":     key,
			"value":   val,
			"version": seq,
			"stale":   stale,
			"node_id": s.node.NodeID(),
		})

	case http.MethodDelete:
		seq, err := s.node.Delete(key)
		if errors.Is(err, cluster.ErrNotLeader) || errors.Is(err, cluster.ErrNoLeader) {
			s.redirectOrErr(w, r)
			return
		}
		if err != nil {
			s.errsTotal.Add(1)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.delsTotal.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"key":     key,
			"version": seq,
			"node_id": s.node.NodeID(),
		})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	var body struct {
		Ops []cluster.BatchItem `json:"ops"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, int64(4*storage.DefaultMaxValueSize))
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		s.errsTotal.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	seq, err := s.node.Batch(body.Ops)
	if errors.Is(err, cluster.ErrNotLeader) || errors.Is(err, cluster.ErrNoLeader) {
		s.redirectOrErr(w, r)
		return
	}
	if err != nil {
		s.errsTotal.Add(1)
		if errors.Is(err, cluster.ErrInvalidInput) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.putsTotal.Add(uint64(len(body.Ops)))
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"count":   len(body.Ops),
		"version": seq,
		"node_id": s.node.NodeID(),
	})
}
