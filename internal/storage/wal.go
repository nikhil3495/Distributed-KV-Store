package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

var (
	ErrChecksumMismatch = errors.New("wal record checksum mismatch")
	ErrShortRead         = errors.New("wal short read")
)

type WALRecordType byte

const (
	RecordTypeEntry    WALRecordType = 1
	RecordTypeState    WALRecordType = 2
	RecordTypeSnapshot WALRecordType = 3
)

// LogEntry represents a Raft log entry.
type LogEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data"` // Serialized command, e.g. PUT/DELETE info
}

// HardState represents the persistent Raft node state.
type HardState struct {
	Term uint64 `json:"term"`
	Vote string `json:"vote"`
}

// SnapshotMetadata logs when a snapshot was taken.
type SnapshotMetadata struct {
	LastIndex uint64 `json:"last_index"`
	LastTerm  uint64 `json:"last_term"`
}

// WAL represents the Write-Ahead Log manager.
type WAL struct {
	mu   sync.Mutex
	file *os.File
	path string
}

// OpenWAL opens or creates a WAL file at the given path.
func OpenWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0666)
	if err != nil {
		return nil, err
	}
	return &WAL{
		file: file,
		path: path,
	}, nil
}

// Append writes a payload with the given record type.
func (w *WAL) appendRecord(recType WALRecordType, payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Record layout:
	// - CRC32 checksum: 4 bytes
	// - Payload Length: 4 bytes
	// - Record Type: 1 byte
	// - Payload: Length bytes

	length := uint32(len(payload))
	header := make([]byte, 9)

	binary.BigEndian.PutUint32(header[4:8], length)
	header[8] = byte(recType)

	// Calculate checksum over Type + Payload
	checksum := crc32.NewIEEE()
	checksum.Write(header[8:9])
	checksum.Write(payload)
	binary.BigEndian.PutUint32(header[0:4], checksum.Sum32())

	// Write header
	if _, err := w.file.Write(header); err != nil {
		return err
	}
	// Write payload
	if _, err := w.file.Write(payload); err != nil {
		return err
	}

	// Flush to disk
	return w.file.Sync()
}

// WriteEntry persists a Raft LogEntry.
func (w *WAL) WriteEntry(entry *LogEntry) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return w.appendRecord(RecordTypeEntry, payload)
}

// WriteState persists the HardState (current term, voted for).
func (w *WAL) WriteState(term uint64, vote string) error {
	state := HardState{Term: term, Vote: vote}
	payload, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return w.appendRecord(RecordTypeState, payload)
}

// WriteSnapshotMarker persists a snapshot metadata record.
func (w *WAL) WriteSnapshotMarker(lastIndex uint64, lastTerm uint64) error {
	meta := SnapshotMetadata{LastIndex: lastIndex, LastTerm: lastTerm}
	payload, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return w.appendRecord(RecordTypeSnapshot, payload)
}

// ReadAll replays the WAL file and returns all recovered log entries,
// the last recorded term, the last voted-for candidate, and the last snapshot index/term.
func (w *WAL) ReadAll() ([]*LogEntry, uint64, string, uint64, uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Reset file offset to start
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, "", 0, 0, err
	}

	var entries []*LogEntry
	var term uint64
	var vote string
	var lastSnapIndex uint64
	var lastSnapTerm uint64

	header := make([]byte, 9)
	for {
		_, err := io.ReadFull(w.file, header)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, 0, "", 0, 0, err
		}

		expectedChecksum := binary.BigEndian.Uint32(header[0:4])
		length := binary.BigEndian.Uint32(header[4:8])
		recType := WALRecordType(header[8])

		payload := make([]byte, length)
		if _, err := io.ReadFull(w.file, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil, 0, "", 0, 0, ErrShortRead
			}
			return nil, 0, "", 0, 0, err
		}

		// Verify Checksum
		checksum := crc32.NewIEEE()
		checksum.Write(header[8:9])
		checksum.Write(payload)
		if checksum.Sum32() != expectedChecksum {
			return nil, 0, "", 0, 0, ErrChecksumMismatch
		}

		switch recType {
		case RecordTypeEntry:
			var entry LogEntry
			if err := json.Unmarshal(payload, &entry); err != nil {
				return nil, 0, "", 0, 0, err
			}
			entries = append(entries, &entry)
		case RecordTypeState:
			var state HardState
			if err := json.Unmarshal(payload, &state); err != nil {
				return nil, 0, "", 0, 0, err
			}
			term = state.Term
			vote = state.Vote
		case RecordTypeSnapshot:
			var meta SnapshotMetadata
			if err := json.Unmarshal(payload, &meta); err != nil {
				return nil, 0, "", 0, 0, err
			}
			lastSnapIndex = meta.LastIndex
			lastSnapTerm = meta.LastTerm
		default:
			return nil, 0, "", 0, 0, fmt.Errorf("unknown wal record type: %d", recType)
		}
	}

	return entries, term, vote, lastSnapIndex, lastSnapTerm, nil
}

// Reset clears the WAL and starts a fresh file.
// Used during snapshot compaction.
func (w *WAL) Reset() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	_ = w.file.Close()
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0666)
	if err != nil {
		return err
	}
	w.file = file
	return nil
}

// Close closes the WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
