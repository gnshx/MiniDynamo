package cluster

import (
	"fmt"
	"testing"
	"time"
)

func TestFollowerReconnectAndCatchUp(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	peers := make([]Peer, 3)
	for i := 0; i < 3; i++ {
		peers[i] = Peer{
			ID:       fmt.Sprintf("node-%d", i+1),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", freePort(t)),
			HTTPAddr: fmt.Sprintf("http://127.0.0.1:%d", freePort(t)),
		}
	}
	nodes := make([]*Node, 3)
	startNode := func(i int, bootstrap bool) *Node {
		n, err := NewNode(Config{
			NodeID:            peers[i].ID,
			RaftAddr:          peers[i].RaftAddr,
			HTTPAddr:          peers[i].HTTPAddr,
			DataDir:           dirs[i],
			Bootstrap:         bootstrap,
			Peers:             peers,
			HeartbeatTimeout:  150 * time.Millisecond,
			ElectionTimeout:   150 * time.Millisecond,
			CommitTimeout:     25 * time.Millisecond,
			LeaderLeaseTimout: 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("start node-%d: %v", i+1, err)
		}
		return n
	}
	for i := 0; i < 3; i++ {
		nodes[i] = startNode(i, i == 0)
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Shutdown()
			}
		}
	}()

	leader := findLeader(t, nodes, 5*time.Second)
	// Pick a follower to disconnect.
	victimIdx := -1
	for i, n := range nodes {
		if n.NodeID() != leader.NodeID() {
			victimIdx = i
			break
		}
	}
	if err := nodes[victimIdx].Shutdown(); err != nil {
		t.Fatalf("shutdown follower: %v", err)
	}
	nodes[victimIdx] = nil

	// Write 30 keys while follower is offline (2/3 majority quorum stays healthy).
	for k := 0; k < 30; k++ {
		if _, err := leader.Put(fmt.Sprintf("missed-%02d", k), fmt.Sprintf("val-%02d", k)); err != nil {
			t.Fatalf("leader Put %d failed while follower offline: %v", k, err)
		}
	}

	// Restart the follower from its exact same persistent DataDir and verify full catch-up!
	nodes[victimIdx] = startNode(victimIdx, false)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		okAll := true
		for k := 0; k < 30; k++ {
			v, _, ok, _ := nodes[victimIdx].GetLocal(fmt.Sprintf("missed-%02d", k))
			if !ok || v != fmt.Sprintf("val-%02d", k) {
				okAll = false
				break
			}
		}
		if okAll {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("restarted follower %s failed to catch up all 30 missed writes", peers[victimIdx].ID)
}
