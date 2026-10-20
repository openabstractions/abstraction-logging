package logging

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGoAdoptionReadmeCompiles(t *testing.T) {
	readme, err := os.ReadFile(filepath.Join("..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, after, found := strings.Cut(strings.ReplaceAll(string(readme), "\r\n", "\n"), "<!-- adoption: go -->\n```go\n")
	block, _, closed := strings.Cut(after, "\n```")
	if !found || !closed || block == "" {
		t.Fatal("logging README is missing its Go adoption program")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "main.go")
	if err := os.WriteFile(path, []byte(block+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", filepath.Join(dir, "adopt-go"), path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the Go logging example: %v\n%s", err, output)
	}
}
