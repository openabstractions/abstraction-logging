package service

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

var (
	attestWriter = logstore.Attestation{By: logstore.BySelf, Hop: 0, Program: "w", Host: "h", UID: logstore.Unknown, GID: logstore.Unknown, PID: 100}
	attestStamp  = logstore.Attestation{By: logstore.ByPeerCred, Verified: true, Host: "h", UID: 1000, GID: 1000, PID: 100, Exe: "/usr/bin/w"}
)

func attestRecord(chain ...logstore.Attestation) logstore.Record {
	return logstore.Record{Schema: logstore.SchemaVersion, Time: logstore.At(time.Unix(0, 0).UTC()), Msg: "m", Identity: logstore.Identity(chain)}
}

func attestStandings(pv logstore.Provenance) string {
	var s []string
	for _, st := range pv.Standing {
		s = append(s, st.String())
	}
	return strings.Join(s, " ")
}

func TestARecordWithoutAWriterClaimGetsAnUnclaimedHopZero(t *testing.T) {
	input := attestRecord()
	input.Attrs = map[string]string{"k": "v"}
	got := attest(input, attestStamp)

	if len(got.Identity) != 2 {
		t.Fatalf("chain %+v", got.Identity)
	}
	if got.Identity[0] != logstore.Unclaimed() {
		t.Fatalf("hop 0 %+v", got.Identity[0])
	}
	first := got.Identity[0]
	if first.By != logstore.ByUnclaimed || first.Verified || first.Hop != 0 || first.UID != logstore.Unknown || first.GID != logstore.Unknown || first.PID != logstore.Unknown || first.Program != "" || first.Exe != "" {
		t.Fatalf("hop 0 asserts something: %+v", first)
	}
	if s := got.Identity[1]; s.Hop != 1 || !s.Verified || s.Exe != attestStamp.Exe {
		t.Fatalf("stamp %+v", s)
	}
	if got.Attrs[logstore.AttrWriterClaim] != "absent" || got.Attrs["k"] != "v" {
		t.Fatalf("attrs %+v", got.Attrs)
	}
	if len(input.Identity) != 0 || len(input.Attrs) != 1 {
		t.Fatalf("caller record rewritten: %+v", input)
	}

	stamp := got.Identity[1]
	pv := logstore.Assess(got, &stamp, logstore.Policy{})
	if s := attestStandings(pv); s != "claimed established" {
		t.Fatalf("standing %q", s)
	}
	if a, ok := pv.Author(); !ok || a.Hop != 1 || a.Exe != attestStamp.Exe {
		t.Fatalf("author %+v %v", a, ok)
	}
	if r, ok := pv.Relay(); !ok || r.Hop != 1 {
		t.Fatalf("relay %+v %v", r, ok)
	}
	if _, ok := pv.Chain.Claimed(); ok {
		t.Fatal("an unclaimed hop 0 was read as the writer's claim")
	}
	if pv.Disputed() {
		t.Fatal("no claim cannot be a dispute")
	}
}

func TestAWriterClaimIsKeptAsHopZero(t *testing.T) {
	input := attestRecord(attestWriter)
	got := attest(input, attestStamp)
	if len(got.Identity) != 2 || got.Identity[0] != attestWriter || got.Identity[1].Hop != 1 {
		t.Fatalf("chain %+v", got.Identity)
	}
	if len(input.Identity) != 1 {
		t.Fatalf("caller chain rewritten: %+v", input.Identity)
	}
	if _, present := got.Attrs[logstore.AttrWriterClaim]; present {
		t.Fatalf("claimed record marked unclaimed: %+v", got.Attrs)
	}
}

func TestUnclaimedSurvivesEncoding(t *testing.T) {
	line, err := attest(attestRecord(), attestStamp).Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := logstore.DecodeRecord(line)
	if err != nil {
		t.Fatal(err)
	}
	if len(back.Identity) != 2 || back.Identity[0] != logstore.Unclaimed() || back.Attrs[logstore.AttrWriterClaim] != "absent" {
		t.Fatalf("decoded %+v", back)
	}
}

// testdata/records/unclaimed-hop0.jsonl is the line a receiving service writes
// for a record that arrived with no writer claim [LOG-I16]. The Python and C++
// readers decode the same file.
func TestUnclaimedFixtureIsWhatTheServiceWrites(t *testing.T) {
	bare := logstore.Record{Schema: logstore.SchemaVersion, Time: logstore.At(time.Unix(0, 0).UTC()), Msg: "no writer claim"}
	stamp := logstore.Attestation{By: "identity/windows", Verified: true, User: "S-1-5-21-1-2-3-1001",
		Exe: `C:\Users\oa\Python312\python.exe`, UID: logstore.Unknown, GID: logstore.Unknown, PID: 4242}
	line, err := attest(bare, stamp).Encode()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join("..", "..", "testdata", "records", "unclaimed-hop0.jsonl")
	committed, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(bytes.TrimRight(committed, "\n"), bytes.TrimRight(line, "\n")) {
		t.Fatalf("%s differs from the service's line (%v); expected:\n%s", path, err, line)
	}

	generated, err := wire.Decode(bytes.TrimRight(committed, "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(generated.Identity) != 2 {
		t.Fatalf("generated reader chain %+v", generated.Identity)
	}
	first, second := generated.Identity[0], generated.Identity[1]
	if first.By != logstore.ByUnclaimed || first.Verified || first.Hop != 0 || first.UID != -1 || first.GID != -1 || first.PID != -1 || first.Program != "" || first.Exe != "" {
		t.Fatalf("generated reader hop 0 %+v", first)
	}
	if second.By != "identity/windows" || !second.Verified || second.Hop != 1 || second.Exe != stamp.Exe {
		t.Fatalf("generated reader hop 1 %+v", second)
	}
	if generated.Attrs[logstore.AttrWriterClaim] != "absent" {
		t.Fatalf("generated reader attrs %+v", generated.Attrs)
	}
}
