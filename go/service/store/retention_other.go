//go:build !windows && !linux && !darwin

package store

import (
	"fmt"
	"os"
	"runtime"
)

func lockRetainedHistory(*os.File) error {
	return fmt.Errorf("logging: retained file provider unsupported on %s", runtime.GOOS)
}

func verifyLogHistoryArchive(*os.Root, *os.Root, string) error { return nil }
func prepareLockedLogHistoryArchive(*os.Root) (bool, error)    { return true, nil }

func logFilesystemBytes(string) (uint64, error) {
	return 0, fmt.Errorf("logging: filesystem size unavailable on %s", runtime.GOOS)
}

func removeLogArtifact(*os.Root, historySegment) error {
	return fmt.Errorf("logging: exact history artifact removal unavailable on %s", runtime.GOOS)
}

func requireSingleLogRepairLink(*os.File) error { return errRetainedHistoryChanged }
