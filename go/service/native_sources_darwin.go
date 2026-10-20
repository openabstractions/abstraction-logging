//go:build darwin

package service

import (
	"fmt"
	"os"
)

// nativePlatformSourceAdapters reads the unified log through /usr/bin/log
// (oslog.go).
func nativePlatformSourceAdapters(runner nativeCommandRunner) map[string]SourceAdapter {
	return map[string]SourceAdapter{oslogSourceID: newOSLogSource(runner)}
}

// nativeCommandPath resolves only the system's log tool, at its fixed path.
func nativeCommandPath(name string) (string, error) {
	if name != "log" {
		return "", fmt.Errorf("unsupported macOS native command %q", name)
	}
	const path = "/usr/bin/log"
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", fmt.Errorf("log unavailable at %s", path)
	}
	return path, nil
}
