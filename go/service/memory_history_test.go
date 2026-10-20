package service

import (
	"path/filepath"
	"testing"
)

// A program reads its own records with no rule, except a shared interpreter:
// every script one python.exe or node.exe runs is the same program, so one
// script would read another's records (LOG-P11; rights RIGHTS-R22).
func TestOwnRecordsExcludeSharedInterpreters(t *testing.T) {
	dir := t.TempDir()
	app := filepath.Join(dir, "app.exe")
	if !ownProgram(app, app) {
		t.Fatal("a program was refused its own records")
	}
	if ownProgram(app, filepath.Join(dir, "other.exe")) {
		t.Fatal("a program was admitted to another program's records")
	}
	for _, name := range []string{"python.exe", "python3", "node.exe", "powershell.exe"} {
		interpreter := filepath.Join(dir, name)
		if ownProgram(interpreter, interpreter) {
			t.Fatalf("shared interpreter %s read its scripts' records with no rule", name)
		}
	}
}
