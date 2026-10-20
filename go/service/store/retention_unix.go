//go:build linux || darwin

package store

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func lockRetainedHistory(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return ErrRetentionOwner
	}
	return err
}

func verifyLogHistoryArchive(root, archive *os.Root, name string) error {
	named, err := root.Lstat(name)
	if err != nil {
		return err
	}
	info, err := archive.Stat(".")
	if err != nil {
		return err
	}
	if !named.IsDir() || !os.SameFile(named, info) {
		return errRetainedHistoryChanged
	}
	return checkLogHistoryDirectory(info)
}

func checkLogHistoryDirectory(info os.FileInfo) error {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.IsDir() || int(stat.Uid) != os.Getuid() || info.Mode().Perm()&0o022 != 0 {
		return ErrRetentionPolicy
	}
	return nil
}

func prepareLockedLogHistoryArchive(archive *os.Root) (readable bool, err error) {
	const modeBits = os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky
	folder, err := archive.Open(".")
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, folder.Close()) }()
	info, err := folder.Stat()
	if err != nil {
		return false, err
	}
	if err = checkLogHistoryDirectory(info); err != nil {
		return false, err
	}
	if info.Mode()&modeBits == 0o700 {
		return true, nil
	}
	// This tightening only takes away access from other accounts. An archive
	// whose owner has chosen fewer permissions remains read-only to the store.
	if info.Mode().Perm()&0o700 != 0o700 {
		return true, os.ErrPermission
	}
	if info.Mode().Perm()&0o044 == 0 {
		return true, ErrRetentionPolicy
	}
	chmodErr := folder.Chmod(0o700)
	info, err = folder.Stat()
	if err != nil {
		return false, errors.Join(chmodErr, err)
	}
	if err := checkLogHistoryDirectory(info); err != nil {
		return false, errors.Join(chmodErr, err)
	}
	if info.Mode()&modeBits != 0o700 {
		chmodErr = errors.Join(chmodErr, ErrRetentionPolicy)
	}
	return true, chmodErr
}

func removeLogArtifact(archive *os.Root, artifact historySegment) error {
	folder, err := archive.Open(".")
	if err != nil {
		return err
	}
	defer folder.Close()
	info, key, err := savedLogIdentity(archive, artifact.name)
	if err != nil {
		return err
	}
	if key != artifact.key || !sameGzipVersion(artifact.info, info) {
		return errRetainedHistoryChanged
	}
	return unix.Unlinkat(int(folder.Fd()), artifact.name, 0)
}

func requireSingleLogRepairLink(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Nlink != 1 {
		return errRetainedHistoryChanged
	}
	return nil
}

func logFilesystemBytes(path string) (uint64, error) {
	var info unix.Statfs_t
	if err := unix.Statfs(path, &info); err != nil {
		return 0, err
	}
	return info.Blocks * uint64(info.Bsize), nil
}
