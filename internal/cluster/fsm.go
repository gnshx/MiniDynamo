package cluster

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/gnshx/MiniDynamo/internal/storage"
	"github.com/hashicorp/raft"
)

// CommandType identifies a replicated command inside the Raft log.
type CommandType string

const (
	CmdPut    CommandType = "put"
	CmdDelete CommandType = "delete"
	CmdBatch  CommandType = "batch"
	CmdGet    CommandType = "get"
)

// ErrInvalidInput marks deterministic client-input validation errors that must
// never enter Raft or poison a replica's health state.
var ErrInvalidInput = errors.New("invalid input")

// BatchItem represents one mutation inside a replicated CmdBatch.
type BatchItem struct {
	Op    string `json:"op"` // "put" | "delete"
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// Command is the JSON payload stored in Raft log entries.
type Command struct {
	Type  CommandType `json:"type"`
	Key   string      `json:"key,omitempty"`
	Value string      `json:"value,omitempty"`
	Ops   []BatchItem `json:"ops,omitempty"`
}

// ValidateCommand checks keys, values, batch operations, and size bounds deterministically.
func ValidateCommand(cmd Command) error {
	switch cmd.Type {
	case CmdPut:
		if len(cmd.Key) == 0 {
			return fmt.Errorf("%w: %v", ErrInvalidInput, storage.ErrKeyEmpty)
		}
		if len(cmd.Key) > storage.DefaultMaxKeySize {
			return fmt.Errorf("%w: %v", ErrInvalidInput, storage.ErrKeyTooLarge)
		}
		if len(cmd.Value) > storage.DefaultMaxValueSize {
			return fmt.Errorf("%w: %v", ErrInvalidInput, storage.ErrValueTooLarge)
		}
		return nil
	case CmdDelete, CmdGet:
		if len(cmd.Key) == 0 {
			return fmt.Errorf("%w: %v", ErrInvalidInput, storage.ErrKeyEmpty)
		}
		if len(cmd.Key) > storage.DefaultMaxKeySize {
			return fmt.Errorf("%w: %v", ErrInvalidInput, storage.ErrKeyTooLarge)
		}
		return nil
	case CmdBatch:
		if len(cmd.Ops) == 0 {
			return fmt.Errorf("%w: batch ops cannot be empty", ErrInvalidInput)
		}
		for i, it := range cmd.Ops {
			if len(it.Key) == 0 {
				return fmt.Errorf("%w: ops[%d]: %v", ErrInvalidInput, i, storage.ErrKeyEmpty)
			}
			if len(it.Key) > storage.DefaultMaxKeySize {
				return fmt.Errorf("%w: ops[%d]: %v", ErrInvalidInput, i, storage.ErrKeyTooLarge)
			}
			switch it.Op {
			case "put":
				if len(it.Value) > storage.DefaultMaxValueSize {
					return fmt.Errorf("%w: ops[%d]: %v", ErrInvalidInput, i, storage.ErrValueTooLarge)
				}
			case "delete":
				// valid
			default:
				return fmt.Errorf("%w: ops[%d]: invalid batch op %q", ErrInvalidInput, i, it.Op)
			}
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown command type %q", ErrInvalidInput, cmd.Type)
	}
}

func isDeterministicValidationErr(err error) bool {
	return errors.Is(err, ErrInvalidInput) ||
		errors.Is(err, storage.ErrKeyEmpty) ||
		errors.Is(err, storage.ErrKeyTooLarge) ||
		errors.Is(err, storage.ErrValueTooLarge) ||
		errors.Is(err, storage.ErrInvalidOp)
}

// ApplyResult is returned from FSM.Apply back to the leader caller.
type ApplyResult struct {
	Seq     uint64 `json:"seq,omitempty"`
	Value   string `json:"value,omitempty"`
	Found   bool   `json:"found,omitempty"`
	Skipped bool   `json:"skipped,omitempty"`
	Err     error  `json:"-"`
}

type snapshotPayload struct {
	AppliedIndex uint64           `json:"applied_index"`
	Records      []storage.Record `json:"records"`
}

// FSM bridges HashiCorp Raft committed log entries into MiniDynamo's custom LSM-tree Engine.
// Deterministic validation errors are rejected cleanly WITHOUT marking the replica unhealthy,
// preventing poison-pill log entries from poisoning all replicas. Genuine storage/persistence
// failures mark the FSM permanently unhealthy so the replica cannot silently diverge.
type FSM struct {
	mu           sync.Mutex
	engine       *storage.Engine
	metaDir      string
	metaPath     string
	appliedIndex uint64
	unhealthyErr error
}

// NewFSM constructs an FSM backed by engine and loads any persisted applied_index watermark.
func NewFSM(engine *storage.Engine, metaDir string) (*FSM, error) {
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		return nil, err
	}
	metaPath := filepath.Join(metaDir, "applied_index.bin")
	var idx uint64
	if b, err := os.ReadFile(metaPath); err == nil && len(b) == 8 {
		idx = binary.LittleEndian.Uint64(b)
	}
	return &FSM{
		engine:       engine,
		metaDir:      metaDir,
		metaPath:     metaPath,
		appliedIndex: idx,
	}, nil
}

// AppliedIndex returns the highest Raft log index durably applied to the storage engine.
func (f *FSM) AppliedIndex() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.appliedIndex
}

// Healthy returns (true, nil) unless a genuine storage or metadata persistence error occurred.
func (f *FSM) Healthy() (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unhealthyErr != nil {
		return false, f.unhealthyErr
	}
	return true, nil
}

func (f *FSM) markUnhealthyLocked(err error) {
	if f.unhealthyErr == nil {
		f.unhealthyErr = err
	}
}

func (f *FSM) persistAppliedIndexLocked(idx uint64) error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], idx)
	tmp := f.metaPath + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(buf[:]); err != nil {
		_ = file.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, f.metaPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	d, err := os.Open(f.metaDir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Apply executes a committed Raft log entry against the custom LSM-tree storage engine.
func (f *FSM) Apply(log *raft.Log) any {
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return ApplyResult{Err: fmt.Errorf("%w: decode raft command: %v", ErrInvalidInput, err)}
	}
	if err := ValidateCommand(cmd); err != nil {
		return ApplyResult{Err: err}
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.unhealthyErr != nil {
		return ApplyResult{Err: fmt.Errorf("replica unhealthy after prior FSM failure: %w", f.unhealthyErr)}
	}

	if cmd.Type == CmdGet {
		val, seq, err := f.engine.Get([]byte(cmd.Key))
		if errors.Is(err, storage.ErrNotFound) {
			return ApplyResult{Found: false}
		}
		if err != nil {
			return ApplyResult{Err: err}
		}
		return ApplyResult{Found: true, Value: string(val), Seq: seq}
	}

	// Idempotent replay protection for mutations.
	if log.Index <= f.appliedIndex {
		return ApplyResult{Skipped: true}
	}

	var seq uint64
	var err error
	switch cmd.Type {
	case CmdPut:
		seq, err = f.engine.Put([]byte(cmd.Key), []byte(cmd.Value))
	case CmdDelete:
		seq, err = f.engine.Delete([]byte(cmd.Key))
	case CmdBatch:
		ops := make([]storage.BatchOp, 0, len(cmd.Ops))
		for _, it := range cmd.Ops {
			switch it.Op {
			case "put":
				ops = append(ops, storage.BatchOp{Op: storage.OpPut, Key: []byte(it.Key), Value: []byte(it.Value)})
			case "delete":
				ops = append(ops, storage.BatchOp{Op: storage.OpDelete, Key: []byte(it.Key)})
			default:
				return ApplyResult{Err: fmt.Errorf("%w: invalid batch op %q", ErrInvalidInput, it.Op)}
			}
		}
		seq, err = f.engine.Batch(ops)
	}
	if err != nil {
		if isDeterministicValidationErr(err) {
			return ApplyResult{Err: fmt.Errorf("%w: %v", ErrInvalidInput, err)}
		}
		f.markUnhealthyLocked(fmt.Errorf("storage apply failed at raft index %d: %w", log.Index, err))
		return ApplyResult{Err: f.unhealthyErr}
	}
	if err := f.persistAppliedIndexLocked(log.Index); err != nil {
		f.markUnhealthyLocked(fmt.Errorf("persist applied_index %d failed: %w", log.Index, err))
		return ApplyResult{Err: f.unhealthyErr}
	}
	f.appliedIndex = log.Index
	return ApplyResult{Seq: seq, Found: true}
}

type fsmSnapshot struct {
	payload []byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.payload); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}

// Snapshot captures the full live LSM state and applied Raft index.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unhealthyErr != nil {
		return nil, f.unhealthyErr
	}
	recs, err := f.engine.Snapshot()
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(snapshotPayload{
		AppliedIndex: f.appliedIndex,
		Records:      recs,
	})
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{payload: data}, nil
}

// Restore replaces the local LSM state with the authoritative snapshot payload.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	var payload snapshotPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.engine.Restore(payload.Records); err != nil {
		f.markUnhealthyLocked(fmt.Errorf("snapshot restore failed: %w", err))
		return f.unhealthyErr
	}
	if err := f.persistAppliedIndexLocked(payload.AppliedIndex); err != nil {
		f.markUnhealthyLocked(fmt.Errorf("persist restored applied_index %d failed: %w", payload.AppliedIndex, err))
		return f.unhealthyErr
	}
	f.appliedIndex = payload.AppliedIndex
	f.unhealthyErr = nil
	return nil
}
