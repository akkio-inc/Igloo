package distributed

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// claimScratch gives each coordinator or worker its own directory. Like
// the engine spill lock, a shared lock keeps the next process from
// sweeping live files. Only the first process after a crash needs to
// reclaim the old directories. Without locks we still get private paths.
func claimScratch(root string) (string, func() error, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return "", nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, "igloo.lock"), os.O_CREATE|os.O_RDONLY, 0600)
	if err != nil {
		return "", nil, err
	}
	if scratchLock(lock, true) == nil {
		entries, _ := os.ReadDir(root)
		for _, entry := range entries {
			if entry.IsDir() && strings.HasPrefix(entry.Name(), "run-") {
				_ = os.RemoveAll(filepath.Join(root, entry.Name()))
			}
		}
	}
	// If locking is unavailable, use a prefix the sweeper never owns.
	prefix := "run-"
	if scratchLock(lock, false) != nil {
		prefix = "private-"
	}
	dir, err := os.MkdirTemp(root, prefix)
	if err != nil {
		_ = lock.Close()
		return "", nil, err
	}
	return dir, func() error {
		return errors.Join(os.RemoveAll(dir), lock.Close())
	}, nil
}
