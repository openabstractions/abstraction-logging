//go:build oa_identitytest

package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/identitytest"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// TestSubjectIdentityABoxPreparesNoPackage: a boxed program's Prepare is
// forbidden; the same image outside a box may prepare (ruling 2026-11-23,
// section 2; LOG-B1).
func TestSubjectIdentityABoxPreparesNoPackage(t *testing.T) {
	image := filepath.Join(t.TempDir(), "node.exe")
	if err := os.WriteFile(image, []byte("inert"), 0o600); err != nil {
		t.Fatal(err)
	}
	boxed := identity.User{Kind: "windows", SID: "owner", Container: identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-7", Box: "node-app/0123456789abcdef"}}
	peers := identitytest.New(t, identitytest.Facts{User: identity.User{Kind: "windows", SID: "owner"}, Path: image}, identitytest.Facts{User: boxed, Path: image})
	if packageForbidden(peers[0]) || !packageForbidden(peers[1]) {
		t.Fatal("box admission of package@1")
	}
}

// TestSubjectIdentityABoxNamesNoPathInAView: a box naming a program path in
// a view selection gets it refused, and the service never opens the path
// (LOG-B1; L7 security review B1).
func TestSubjectIdentityABoxNamesNoPathInAView(t *testing.T) {
	image := filepath.Join(t.TempDir(), "node.exe")
	target := filepath.Join(t.TempDir(), "other.exe")
	for _, path := range []string{image, target} {
		if err := os.WriteFile(path, []byte("inert"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	boxed := identity.User{Kind: "windows", SID: "owner", Container: identity.Container{Kind: "appcontainer", ID: "S-1-15-2-1-2-3-4-5-6-7", Box: "node-app/0123456789abcdef"}}
	peer := identitytest.New(t, identitytest.Facts{User: boxed, Path: image})[0]
	opened := false
	stop, ok := identity.ObserveOpens(func(path string) {
		if strings.EqualFold(filepath.Clean(path), filepath.Clean(target)) {
			opened = true
		}
	})
	if !ok {
		t.Skip("this build observes no opens")
	}
	defer stop()
	v := &viewRequest{receiver: &receiver{ctx: context.Background(), applicationPolicy: appPermit()}, peer: peer, boxed: true,
		selection: wire.ViewSelection{Programs: []string{target}, Sources: []string{"windows/application"}, IncludeOA: true}}
	if err := v.decide(context.Background()); err != nil {
		t.Fatal(err)
	}
	if opened || len(v.targets) != 0 || len(v.refused) != 2 {
		t.Fatalf("opened %v, targets %v, refused %v", opened, v.targets, v.refused)
	}
}
