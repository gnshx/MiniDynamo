package manifest

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/gnshx/MiniDynamo/internal/storage/sstable"
)

const FileName = "MANIFEST.json"

// Manifest durably tracks the active set of SSTables and WAL reclamation watermark.
type Manifest struct {
	Version        int            `json:"version"`
	NextTableID    uint64         `json:"next_table_id"`
	LastFlushedSeq uint64         `json:"last_flushed_seq"`
	Tables         []sstable.Meta `json:"tables"`
}

// Load reads MANIFEST.json from dir, or returns an empty initialized Manifest if absent.
func Load(dir string) (*Manifest, error) {
	path := filepath.Join(dir, FileName)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &Manifest{Version: 1, NextTableID: 1}, nil
		}
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Version == 0 {
		m.Version = 1
	}
	if m.NextTableID == 0 {
		m.NextTableID = 1
	}
	return &m, nil
}

// Save atomically persists MANIFEST.json via write-tmp -> fsync -> rename -> dir fsync.
func (m *Manifest) Save(dir string) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := filepath.Join(dir, FileName+".tmp")
	finalPath := filepath.Join(dir, FileName)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Clone returns a deep copy of the manifest metadata.
func (m *Manifest) Clone() *Manifest {
	cp := &Manifest{
		Version:        m.Version,
		NextTableID:    m.NextTableID,
		LastFlushedSeq: m.LastFlushedSeq,
		Tables:         make([]sstable.Meta, len(m.Tables)),
	}
	copy(cp.Tables, m.Tables)
	return cp
}
