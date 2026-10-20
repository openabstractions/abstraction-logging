//go:build oa_identitytest

package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/identitytest"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// TestABoxNeverReadsTheSystemsLogs: the system's log sources are an operator
// read; a boxed caller is refused even when its rights would permit it, and
// the same image outside a box keeps its rights' answer (LOG-B1).
func TestABoxNeverReadsTheSystemsLogs(t *testing.T) {
	image := filepath.Join(t.TempDir(), "node.exe")
	if err := os.WriteFile(image, []byte("inert"), 0o600); err != nil {
		t.Fatal(err)
	}
	boxed := identity.User{Kind: "windows", SID: "owner", Container: identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-7", Box: "node-app/0123456789abcdef"}}
	peers := identitytest.New(t, identitytest.Facts{User: identity.User{Kind: "windows", SID: "owner"}, Path: image}, identitytest.Facts{User: boxed, Path: image})
	r := &receiver{ctx: context.Background(), sourcePolicy: func(context.Context, *identity.Peer, string, string) error { return nil }}
	if got := r.authorizeSource(peers[0], "windows.application"); got != wire.HistoryPageOutcomePage {
		t.Fatalf("the image outside a box: %s", got)
	}
	if got := r.authorizeSource(peers[1], "windows.application"); got != wire.HistoryPageOutcomeForbidden {
		t.Fatalf("a box read the system's logs: %s", got)
	}
}

// TestABoxNeverReadsEveryApplicationsHistory: the whole history (reader@1)
// is an operator read; a box is refused before any policy runs (LOG-B1).
func TestABoxNeverReadsEveryApplicationsHistory(t *testing.T) {
	image := filepath.Join(t.TempDir(), "node.exe")
	if err := os.WriteFile(image, []byte("inert"), 0o600); err != nil {
		t.Fatal(err)
	}
	boxed := identity.User{Kind: "windows", SID: "owner", Container: identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-7", Box: "node-app/0123456789abcdef"}}
	peer := identitytest.New(t, identitytest.Facts{User: boxed, Path: image})[0]
	if _, boxedPeer := identity.BoxSubjectOf(peer); !boxedPeer {
		t.Fatal("the fixture is no box")
	}
	asked := false
	r := &receiver{ctx: context.Background(), owner: "owner", history: func(context.Context, *identity.Peer) error { asked = true; return nil }}
	if err := r.authorizeHistoryFor(peer); err == nil || asked {
		t.Fatalf("a box read every application's history: %v (policy asked %v)", err, asked)
	}
}
