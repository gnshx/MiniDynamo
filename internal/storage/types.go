package storage

import (
	"github.com/gnshx/MiniDynamo/internal/storage/record"
)

type OpType = record.OpType
type DurabilityMode = record.DurabilityMode
type Record = record.Record
type BatchOp = record.BatchOp

const (
	OpPut                   = record.OpPut
	OpDelete                = record.OpDelete
	DurabilitySync          = record.DurabilitySync
	DurabilityAsync         = record.DurabilityAsync
	DurabilityNone          = record.DurabilityNone
	DefaultMaxKeySize       = record.DefaultMaxKeySize
	DefaultMaxValueSize     = record.DefaultMaxValueSize
	DefaultMemTableMaxBytes = record.DefaultMemTableMaxBytes
)

var (
	ErrNotFound       = record.ErrNotFound
	ErrKeyEmpty       = record.ErrKeyEmpty
	ErrKeyTooLarge    = record.ErrKeyTooLarge
	ErrValueTooLarge  = record.ErrValueTooLarge
	ErrCorruptWAL     = record.ErrCorruptWAL
	ErrCorruptSSTable = record.ErrCorruptSSTable
	ErrClosed         = record.ErrClosed
	ErrInvalidOp      = record.ErrInvalidOp
	CloneBytes        = record.CloneBytes
)
