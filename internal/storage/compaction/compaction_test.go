package compaction

import (
	"testing"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

func TestMergeKWayNewestWinsAndTombstoneSafety(t *testing.T) {
	runNew := []record.Record{
		{Seq: 10, Op: record.OpDelete, Key: []byte("a")},
		{Seq: 11, Op: record.OpPut, Key: []byte("b"), Value: []byte("b-new")},
	}
	runOld := []record.Record{
		{Seq: 1, Op: record.OpPut, Key: []byte("a"), Value: []byte("a-old")},
		{Seq: 2, Op: record.OpPut, Key: []byte("b"), Value: []byte("b-old")},
		{Seq: 3, Op: record.OpPut, Key: []byte("c"), Value: []byte("c-only")},
	}

	// Non-bottom compaction: tombstone for "a" MUST be kept.
	keep := MergeKWay([][]record.Record{runNew, runOld}, false)
	if len(keep) != 3 {
		t.Fatalf("want 3 records keeping tombstone, got %d: %+v", len(keep), keep)
	}
	if string(keep[0].Key) != "a" || keep[0].Op != record.OpDelete {
		t.Fatalf("tombstone lost: %+v", keep[0])
	}
	if string(keep[1].Value) != "b-new" {
		t.Fatalf("expected newest value b-new, got %q", keep[1].Value)
	}

	// Bottommost compaction: tombstone for "a" safely dropped, "a" does NOT resurrect.
	dropped := MergeKWay([][]record.Record{runNew, runOld}, true)
	if len(dropped) != 2 || string(dropped[0].Key) != "b" || string(dropped[1].Key) != "c" {
		t.Fatalf("unexpected bottommost output: %+v", dropped)
	}
}
