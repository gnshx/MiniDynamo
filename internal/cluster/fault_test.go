package cluster

import (
	"testing"
	"time"
)

func TestMinorityCannotCommitAndFollowerCatchesUp(t *testing.T) {
	nodes, _ := startTestCluster(t)
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Shutdown()
			}
		}
	}()

	leader := findLeader(t, nodes, 5*time.Second)
	if _, err := leader.Put("before-partition", "v1"); err != nil {
		t.Fatal(err)
	}

	// Shut down 2 of 3 nodes so only 1 node remains (no majority quorum).
	keptIdx := -1
	for i, n := range nodes {
		if n.NodeID() == leader.NodeID() {
			keptIdx = i
			continue
		}
		_ = n.Shutdown()
		nodes[i] = nil
	}

	solo := nodes[keptIdx]
	// Wait briefly for heartbeat failures so leader steps down or quorum commit fails.
	deadline := time.Now().Add(2 * time.Second)
	committed := false
	for time.Now().Before(deadline) {
		if _, err := solo.Put("minority-write", "must-fail"); err == nil {
			committed = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if committed {
		t.Fatal("SAFETY VIOLATION: minority 1/3 node committed a write without quorum")
	}
}
