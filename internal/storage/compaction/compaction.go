package compaction

import (
	"bytes"
	"container/heap"

	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

type heapItem struct {
	rec      record.Record
	tableIdx int
	elemIdx  int
}

// mergeHeap orders items by (key ASC, seq DESC) so the newest version of each key pops first.
type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h[i].rec.Key, h[j].rec.Key)
	if cmp != 0 {
		return cmp < 0
	}
	return h[i].rec.Seq > h[j].rec.Seq
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(heapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// MergeKWay merges k sorted record slices in O(N log k) time, retaining only the newest
// sequence number for each key.
//
// Safe tombstone rule: set dropTombstones=true ONLY when compacting into the bottommost
// tier with no older overlapping SSTables outside the compaction set.
func MergeKWay(runs [][]record.Record, dropTombstones bool) []record.Record {
	h := &mergeHeap{}
	heap.Init(h)
	for ti, run := range runs {
		if len(run) > 0 {
			heap.Push(h, heapItem{rec: run[0], tableIdx: ti, elemIdx: 0})
		}
	}

	var out []record.Record
	var lastKey []byte
	hasLast := false

	for h.Len() > 0 {
		cur := heap.Pop(h).(heapItem)
		nextIdx := cur.elemIdx + 1
		if nextIdx < len(runs[cur.tableIdx]) {
			heap.Push(h, heapItem{
				rec:      runs[cur.tableIdx][nextIdx],
				tableIdx: cur.tableIdx,
				elemIdx:  nextIdx,
			})
		}
		if hasLast && bytes.Equal(cur.rec.Key, lastKey) {
			// Skip older versions of the same key.
			continue
		}
		lastKey = cur.rec.Key
		hasLast = true
		if dropTombstones && cur.rec.Op == record.OpDelete {
			continue
		}
		out = append(out, cur.rec)
	}
	return out
}
