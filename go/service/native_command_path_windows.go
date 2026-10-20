//go:build windows

package service

import (
	"fmt"

	"golang.org/x/sys/windows"
)

// protectedCommandEnvironment is the whole environment of the elevated
// helper's native children: SystemRoot and windir from the Windows directory,
// PATH as the system directory alone, and LC_ALL=C (LOG-N1).
func protectedCommandEnvironment() ([]string, error) {
	system, err := windows.GetSystemDirectory()
	if err != nil {
		return nil, fmt.Errorf("Windows system directory unavailable: %w", err)
	}
	root, err := windows.GetSystemWindowsDirectory()
	if err != nil {
		return nil, fmt.Errorf("Windows directory unavailable: %w", err)
	}
	return []string{"SystemRoot=" + root, "windir=" + root, "PATH=" + system, "LC_ALL=C"}, nil
}

// nativeCommandPath resolves no program on Windows: its sources read the
// Event Log through the Event Log API in-process.
func nativeCommandPath(name string) (string, error) {
	return "", fmt.Errorf("no native command on Windows: %q", name)
}
