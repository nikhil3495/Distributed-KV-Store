package storage

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestWALBasic(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "wal-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	walPath := filepath.Join(tmpDir, "test.wal")
	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("failed to open wal: %v", err)
	}

	// Write State
	if err := wal.WriteState(2, "node-1"); err != nil {
		t.Fatalf("failed to write state: %v", err)
	}

	// Write Entries
	entries := []*LogEntry{
		{Index: 1, Term: 1, Data: []byte("cmd-1")},
		{Index: 2, Term: 2, Data: []byte("cmd-2")},
	}
	for _, entry := range entries {
		if err := wal.WriteEntry(entry); err != nil {
			t.Fatalf("failed to write entry: %v", err)
		}
	}

	// Write Snapshot Marker
	if err := wal.WriteSnapshotMarker(10, 2); err != nil {
		t.Fatalf("failed to write snapshot marker: %v", err)
	}

	// Close
	wal.Close()

	// Re-open and verify
	wal2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("failed to reopen wal: %v", err)
	}
	defer wal2.Close()

	recEntries, term, vote, lastSnapIndex, lastSnapTerm, err := wal2.ReadAll()
	if err != nil {
		t.Fatalf("failed to read wal: %v", err)
	}

	if term != 2 {
		t.Fatalf("expected term 2, got %d", term)
	}
	if vote != "node-1" {
		t.Fatalf("expected vote node-1, got %s", vote)
	}
	if lastSnapIndex != 10 || lastSnapTerm != 2 {
		t.Fatalf("expected snapshot index 10 and term 2, got %d and %d", lastSnapIndex, lastSnapTerm)
	}

	if len(recEntries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(recEntries))
	}
	if recEntries[0].Index != 1 || string(recEntries[0].Data) != "cmd-1" {
		t.Fatalf("unexpected entry 0: %+v", recEntries[0])
	}
	if recEntries[1].Index != 2 || string(recEntries[1].Data) != "cmd-2" {
		t.Fatalf("unexpected entry 1: %+v", recEntries[1])
	}
}

func TestWALCorruption(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "wal-test-corruption")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	walPath := filepath.Join(tmpDir, "test.wal")
	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("failed to open wal: %v", err)
	}

	if err := wal.WriteState(1, "node-1"); err != nil {
		t.Fatalf("failed to write state: %v", err)
	}
	wal.Close()

	// Corrupt a byte in the file
	f, err := os.OpenFile(walPath, os.O_RDWR, 0666)
	if err != nil {
		t.Fatalf("failed to open file for writing: %v", err)
	}
	// Seek to byte 12 (somewhere inside the payload/header)
	if _, err := f.Seek(12, io.SeekStart); err != nil {
		t.Fatalf("seek failed: %v", err)
	}
	if _, err := f.Write([]byte{0xFF}); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	f.Close()

	// Open and ReadAll, should return ErrChecksumMismatch
	wal2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("failed to reopen wal: %v", err)
	}
	defer wal2.Close()

	_, _, _, _, _, err = wal2.ReadAll()
	if !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}
}

func TestWALReset(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "wal-test-reset")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	walPath := filepath.Join(tmpDir, "test.wal")
	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("failed to open wal: %v", err)
	}

	_ = wal.WriteState(5, "node-2")
	_ = wal.Reset()

	// Replay a reset WAL, should be empty
	entries, term, vote, lastSnapIndex, lastSnapTerm, err := wal.ReadAll()
	if err != nil {
		t.Fatalf("failed to read wal: %v", err)
	}
	if len(entries) != 0 || term != 0 || vote != "" || lastSnapIndex != 0 || lastSnapTerm != 0 {
		t.Fatalf("expected empty WAL after reset, got entries=%d, term=%d, vote=%s", len(entries), term, vote)
	}
}
