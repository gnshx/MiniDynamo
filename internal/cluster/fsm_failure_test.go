package cluster

import (
	"encoding/json"
	"testing"

	"github.com/gnshx/MiniDynamo/internal/storage"
	"github.com/hashicorp/raft"
)

func TestFSMMarksUnhealthyOnStorageFailureAndRefusesDivergence(t *testing.T) {
	dir := t.TempDir()
	eng, err := storage.Open(storage.Config{Dir: dir, Durability: storage.DurabilitySync})
	if err != nil {
		t.Fatal(err)
	}
	fsm, err := NewFSM(eng, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	putBytes, _ := json.Marshal(Command{Type: CmdPut, Key: "k1", Value: "v1"})
	res := fsm.Apply(&raft.Log{Index: 1, Data: putBytes}).(ApplyResult)
	if res.Err != nil || fsm.AppliedIndex() != 1 {
		t.Fatalf("expected index 1 applied, got res=%+v idx=%d", res, fsm.AppliedIndex())
	}
	if ok, _ := fsm.Healthy(); !ok {
		t.Fatal("expected FSM healthy after valid apply")
	}

	// Simulate underlying disk/storage failure by closing engine before next committed Raft entry.
	_ = eng.Close()
	put2Bytes, _ := json.Marshal(Command{Type: CmdPut, Key: "k2", Value: "v2"})
	res2 := fsm.Apply(&raft.Log{Index: 2, Data: put2Bytes}).(ApplyResult)
	if res2.Err == nil {
		t.Fatal("expected Apply error after storage failure")
	}
	if fsm.AppliedIndex() != 1 {
		t.Fatalf("appliedIndex must NOT advance past failed entry: got %d want 1", fsm.AppliedIndex())
	}
	if ok, _ := fsm.Healthy(); ok {
		t.Fatal("expected FSM marked unhealthy after storage failure")
	}

	// Subsequent committed entries MUST fail loudly instead of silently advancing past index 2.
	put3Bytes, _ := json.Marshal(Command{Type: CmdPut, Key: "k3", Value: "v3"})
	res3 := fsm.Apply(&raft.Log{Index: 3, Data: put3Bytes}).(ApplyResult)
	if res3.Err == nil || fsm.AppliedIndex() != 1 {
		t.Fatalf("unhealthy FSM must refuse subsequent mutations: res3=%+v idx=%d", res3, fsm.AppliedIndex())
	}
}
