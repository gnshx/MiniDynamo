package cluster

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestInvalidBatchRejectedAndCannotPoisonThreeNodeCluster(t *testing.T) {
	nodes, _ := startTestCluster(t)
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Shutdown()
			}
		}
	}()

	leader := findLeader(t, nodes, 5*time.Second)

	// 1. Pre-Raft validation rejects invalid batch before consensus.
	_, err := leader.Batch([]BatchItem{{Op: "put", Key: "", Value: "test"}})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty key batch, got %v", err)
	}

	// 2. Defense-in-depth: even if a committed invalid batch reaches FSM.Apply directly
	//    across ALL 3 replicas, none of them become unhealthy!
	badPayload, _ := json.Marshal(Command{
		Type: CmdBatch,
		Ops:  []BatchItem{{Op: "put", Key: "", Value: "test"}},
	})
	fut := leader.raft.Apply(badPayload, 5*time.Second)
	if err := fut.Error(); err != nil {
		t.Fatalf("unexpected raft transport error: %v", err)
	}
	if res := fut.Response().(ApplyResult); !errors.Is(res.Err, ErrInvalidInput) {
		t.Fatalf("expected FSM ErrInvalidInput, got %+v", res)
	}

	// Wait briefly for all followers to apply the committed poison entry, then assert ALL healthy.
	time.Sleep(150 * time.Millisecond)
	for _, n := range nodes {
		if ok, herr := n.fsm.Healthy(); !ok {
			t.Fatalf("replica %s poisoned by invalid batch! err=%v", n.NodeID(), herr)
		}
	}

	// 3. Subsequent valid writes and strong reads continue working on the cluster.
	if _, err := leader.Put("after-invalid", "healthy"); err != nil {
		t.Fatalf("Put after invalid batch failed: %v", err)
	}
	val, _, found, err := leader.GetStrong("after-invalid")
	if err != nil || !found || val != "healthy" {
		t.Fatalf("GetStrong after invalid batch got=%q found=%v err=%v", val, found, err)
	}
}
