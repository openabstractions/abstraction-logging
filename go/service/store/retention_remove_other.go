//go:build !windows

package store

import "os"

func savedLogIdentity(archive *os.Root, name string) (os.FileInfo, string, error) {
	info, err := archive.Lstat(name)
	if err != nil {
		return nil, "", err
	}
	if !info.Mode().IsRegular() {
		return nil, "", errRetainedHistoryChanged
	}
	key, err := entryKey(archive, name)
	return info, key, err
}

func openSavedLogRecovery(archive *os.Root, name string) (*os.File, error) {
	return archive.OpenFile(name, os.O_RDWR, 0)
}

func removeSavedLog(archive *os.Root, segment historySegment) error {
	if segment.blocked {
		return errDamagedLogRemovalUnsupported
	}
	info, key, err := savedLogIdentity(archive, segment.name)
	if err != nil {
		return err
	}
	if key != segment.key || !sameGzipVersion(segment.info, info) {
		return errRetainedHistoryChanged
	}
	return archive.Remove(segment.name)
}
