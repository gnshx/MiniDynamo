package cluster

import (
	"fmt"
	"net"
	"testing"
	"time"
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

func startTestCluster(t *testing.T) ([]*Node, []Peer) {
	t.Helper()
	peers := make([]Peer, 3)
	for i := 0; i < 3; i++ {
		peers[i] = Peer{
			ID:       fmt.Sprintf("node-%d", i+1),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", freePort(t)),
			HTTPAddr: fmt.Sprintf("http://127.0.0.1:%d", freePort(t)),
		}
	}
	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		n, err := NewNode(Config{
			NodeID:            peers[i].ID,
			RaftAddr:          peers[i].RaftAddr,
			HTTPAddr:          peers[i].HTTPAddr,
			DataDir:           t.TempDir(),
			Bootstrap:         i == 0,
			Peers:             peers,
			HeartbeatTimeout:  150 * time.Millisecond,
			ElectionTimeout:   150 * time.Millisecond,
			CommitTimeout:     25 * time.Millisecond,
			LeaderLeaseTimout: 100 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("start node-%d: %v", i+1, err)
		}
		nodes[i] = n
	}
	return nodes, peers
}

func findLeader(t *testing.T, nodes []*Node, timeout time.Duration) *Node {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n != nil && n.IsLeader() {
				return n
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Raft leader")
	return nil
}

func TestThreeNodeReplicationFailoverAndSnapshot(t *testing.T) {
	nodes, _ := startTestCluster(t)
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Shutdown()
			}
		}
	}()

	leader := findLeader(t, nodes, 5*time.Second)
	seq, err := leader.Put("user-101", "Ganesh")
	if err != nil || seq == 0 {
		t.Fatalf("leader Put seq=%d err=%v", seq, err)
	}

	val, _, found, err := leader.GetStrong("user-101")
	if err != nil || !found || val != "Ganesh" {
		t.Fatalf("strong Get got=%q found=%v err=%v", val, found, err)
	}

	// Verify followers replicate the write and serve it via stale-labeled local GET.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		allSynced := true
		for _, n := range nodes {
			if v, _, ok, _ := n.GetLocal("user-101"); !ok || v != "Ganesh" {
				allSynced = false
			}
		}
		if allSynced {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	for _, n := range nodes {
		if v, _, ok, _ := n.GetLocal("user-101"); !ok || v != "Ganesh" {
			t.Fatalf("node %s failed to replicate user-101: ok=%v val=%q", n.NodeID(), ok, v)
		}
	}

	// Trigger snapshot on leader.
	if err := leader.SnapshotNow(); err != nil {
		t.Fatalf("SnapshotNow: %v", err)
	}

	// Kill the leader and verify surviving quorum elects a new leader preserving acknowledged write.
	killedID := leader.NodeID()
	for i, n := range nodes {
		if n != nil && n.NodeID() == killedID {
			if err := n.Shutdown(); err != nil {
				t.Fatalf("shutdown leader: %v", err)
			}
			nodes[i] = nil
			break
		}
	}

	newLeader := findLeader(t, nodes, 5*time.Second)
	if newLeader.NodeID() == killedID {
		t.Fatalf("expected new leader different from killed %s", killedID)
	}
	got, _, ok, err := newLeader.GetStrong("user-101")
	if err != nil || !ok || got != "Ganesh" {
		t.Fatalf("acknowledged write lost after leader failover! got=%q ok=%v err=%v", got, ok, err)
	}

	// New leader accepts writes while 1 node is down (2/3 majority quorum).
	if _, err := newLeader.Put("after-failover", "alive"); err != nil {
		t.Fatalf("new leader Put failed: %v", err)
	}
	if got2, _, ok2, err := newLeader.GetStrong("after-failover"); err != nil || !ok2 || got2 != "alive" {
		t.Fatalf("after-failover Get got=%q ok=%v err=%v", got2, ok2, err)
	}
}
