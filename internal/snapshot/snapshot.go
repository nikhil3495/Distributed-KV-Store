package snapshot

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
)

type SnapshotData struct {
	LastIndex uint64            `json:"last_index"`
	LastTerm  uint64            `json:"last_term"`
	State     map[string]string `json:"state"`
}

// SaveSnapshot serializes the state to a new snapshot file.
func SaveSnapshot(dir string, index uint64, term uint64, state map[string]string) (string, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", err
	}

	data := SnapshotData{
		LastIndex: index,
		LastTerm:  term,
		State:     state,
	}

	bytes, err := json.Marshal(data)
	if err != nil {
		return "", err
	}

	filename := fmt.Sprintf("snapshot_%d_%d.snap", index, term)
	path := filepath.Join(dir, filename)

	// Write atomically using a temporary file
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, bytes, 0644); err != nil {
		return "", err
	}

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}

	return path, nil
}

// LoadSnapshot reads a snapshot from a file.
func LoadSnapshot(path string) (map[string]string, uint64, uint64, error) {
	bytes, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, 0, err
	}

	var data SnapshotData
	if err := json.Unmarshal(bytes, &data); err != nil {
		return nil, 0, 0, err
	}

	return data.State, data.LastIndex, data.LastTerm, nil
}

// FindLatestSnapshot scans the directory for snapshot files and returns the path to the latest one,
// along with its index and term. Returns empty if no snapshots exist.
func FindLatestSnapshot(dir string) (string, uint64, uint64, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", 0, 0, err
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		return "", 0, 0, err
	}

	var latestPath string
	var latestIndex uint64
	var latestTerm uint64

	re := regexp.MustCompile(`^snapshot_(\d+)_(\d+)\.snap$`)

	for _, file := range files {
		if file.IsDir() {
			continue
		}
		matches := re.FindStringSubmatch(file.Name())
		if len(matches) == 3 {
			idx, _ := strconv.ParseUint(matches[1], 10, 64)
			trm, _ := strconv.ParseUint(matches[2], 10, 64)

			if idx > latestIndex {
				latestIndex = idx
				latestTerm = trm
				latestPath = filepath.Join(dir, file.Name())
			}
		}
	}

	return latestPath, latestIndex, latestTerm, nil
}
