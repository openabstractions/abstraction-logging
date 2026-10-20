//go:build windows

package store

import (
	"errors"
	"fmt"
	"os"
	"unsafe"

	"github.com/openabstractions/abstraction-identity/fileid"
	"golang.org/x/sys/windows"
)

func openLogHistoryName(folder *os.File, name string, access, share, options uint32) (*os.File, error) {
	leaf, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return nil, err
	}
	attrs := windows.OBJECT_ATTRIBUTES{
		Length:        uint32(unsafe.Sizeof(windows.OBJECT_ATTRIBUTES{})),
		RootDirectory: windows.Handle(folder.Fd()),
		ObjectName:    leaf,
		Attributes:    windows.OBJ_CASE_INSENSITIVE,
	}
	const noRecall = 0x00400000
	if options == windows.FILE_NON_DIRECTORY_FILE {
		options |= noRecall
	}
	var handle windows.Handle
	var status windows.IO_STATUS_BLOCK
	err = windows.NtCreateFile(&handle, access|windows.SYNCHRONIZE, &attrs, &status, nil, 0, share,
		windows.FILE_OPEN, options|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT|windows.FILE_OPEN_FOR_BACKUP_INTENT, 0, 0)
	if err != nil {
		var native windows.NTStatus
		if errors.As(err, &native) {
			return nil, native.Errno()
		}
		return nil, err
	}
	var info windows.ByHandleFileInformation
	err = windows.GetFileInformationByHandle(handle, &info)
	if err != nil || info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DEVICE) != 0 {
		return nil, errors.Join(err, errRetainedHistoryChanged, windows.CloseHandle(handle))
	}
	return os.NewFile(uintptr(handle), name), nil
}

func verifyLogHistoryArchive(root, archive *os.Root, name string) error {
	parent, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open parent history folder: %w", err)
	}
	defer parent.Close()
	expected, err := openLogHistoryName(parent, name, windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_DIRECTORY_FILE)
	if err != nil {
		return fmt.Errorf("open named history folder without following links: %w", err)
	}
	defer expected.Close()
	actual, err := archive.Open(".")
	if err != nil {
		return fmt.Errorf("open retained history folder: %w", err)
	}
	defer actual.Close()
	want, err := fileid.FileKeyOf(expected)
	if err != nil {
		return fmt.Errorf("identify named history folder: %w", err)
	}
	got, err := fileid.FileKeyOf(actual)
	if err != nil {
		return fmt.Errorf("identify retained history folder: %w", err)
	}
	if want != got {
		return errRetainedHistoryChanged
	}
	return nil
}

func savedLogIdentity(archive *os.Root, name string) (os.FileInfo, string, error) {
	folder, err := archive.Open(".")
	if err != nil {
		return nil, "", err
	}
	defer folder.Close()
	f, err := openLogHistoryName(folder, name, windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	return heldSegment(f)
}

func openSavedLogRecovery(archive *os.Root, name string) (*os.File, error) {
	folder, err := archive.Open(".")
	if err != nil {
		return nil, err
	}
	defer folder.Close()
	return openLogHistoryName(folder, name, windows.FILE_READ_DATA|windows.FILE_WRITE_DATA|windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ, windows.FILE_NON_DIRECTORY_FILE)
}

func requireSingleLogRepairLink(f *os.File) error {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return err
	}
	if info.NumberOfLinks != 1 {
		return errRetainedHistoryChanged
	}
	return nil
}

func removeLogArtifact(archive *os.Root, artifact historySegment) error {
	return removeSavedLog(archive, artifact)
}

func removeSavedLog(archive *os.Root, segment historySegment) error {
	if segment.info == nil || segment.key == "" {
		return errRetainedHistoryChanged
	}
	folder, err := archive.Open(".")
	if err != nil {
		return err
	}
	defer folder.Close()
	f, err := openLogHistoryName(folder, segment.name, windows.DELETE|windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		return err
	}
	info, key, err := heldSegment(f)
	if err != nil || key != segment.key || !sameGzipVersion(segment.info, info) {
		return errors.Join(err, errRetainedHistoryChanged, f.Close())
	}
	flags := uint32(windows.FILE_DISPOSITION_DELETE | windows.FILE_DISPOSITION_POSIX_SEMANTICS)
	err = windows.SetFileInformationByHandle(windows.Handle(f.Fd()), windows.FileDispositionInfoEx,
		(*byte)(unsafe.Pointer(&flags)), uint32(unsafe.Sizeof(flags)))
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if _, err := archive.Lstat(segment.name); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(err, errRetainedHistoryChanged)
	}
	return nil
}
