package raft

import (
	"os"
	"path/filepath"
	"sync"
)

// Storage keeps a node's persistent state safe across crashes
// ("the notebook in the drawer").
type Storage interface {
	Save(state []byte) error
	Load() ([]byte, error)
}

// FileStorage saves state to a file. It writes a temp file and renames it so
// a crash in the middle of a write never leaves a half-written file.
type FileStorage struct {
	mu   sync.Mutex
	path string
}

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FileStorage{path: filepath.Join(dir, "raft-state.gob")}, nil
}

func (fs *FileStorage) Save(state []byte) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	tmp := fs.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(state); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, fs.path)
}

func (fs *FileStorage) Load() ([]byte, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	data, err := os.ReadFile(fs.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	return data, err
}

// MemStorage keeps state in memory. Tests use it and "crash" a node by
// starting a new one from a copy of its storage.
type MemStorage struct {
	mu   sync.Mutex
	data []byte
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (ms *MemStorage) Save(state []byte) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.data = append([]byte(nil), state...)
	return nil
}

func (ms *MemStorage) Load() ([]byte, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return append([]byte(nil), ms.data...), nil
}

// Copy returns an independent copy, like taking the notebook out of the drawer.
func (ms *MemStorage) Copy() *MemStorage {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return &MemStorage{data: append([]byte(nil), ms.data...)}
}
