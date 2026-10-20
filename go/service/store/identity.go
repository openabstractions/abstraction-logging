package store

import "os"

// Identity is an ordered chain, one attestation per hop, counting from the
// writer. Hop 0 is the writer's own claim about itself; hop k is what the k-th
// receiver established about the party that handed it the record.
//
// Every hop appends and nothing is removed, including a claim this layer
// believes to be false: a lie is evidence, and the reader has the context to
// judge it that the writer does not.
type Identity []Attestation

// Attestation is one party's statement about one party.
//
// Verified is the appending party's own assertion that it established the
// subject's identity rather than copied it. On the wire that assertion is the
// same bytes whether it is true or forged, so a receiver never reads trust out
// of it: what a hop is worth to a receiver is its Standing, computed by Assess
// from something the receiver holds outside the record.
type Attestation struct {
	// By names the mechanism that answered, never the party: "self" for the
	// writer's own claim, otherwise the system facility — "so_peercred",
	// "file_owner", "peer_cert". An unrecognised mechanism is unverified.
	By       string `json:"by"`
	Verified bool   `json:"verified"`
	Hop      int    `json:"hop"`

	Program string `json:"program,omitempty"`
	Host    string `json:"host,omitempty"`
	User    string `json:"user,omitempty"`
	Exe     string `json:"exe,omitempty"`

	// -1 is not established, so that 0 keeps its real meaning: uid 0 is the
	// superuser and a provider that could not determine a uid must not look
	// like one that determined root.
	UID int `json:"uid"`
	GID int `json:"gid"`
	PID int `json:"pid"`

	// Key and MAC bind this attestation to the record it was made about, under
	// a key the operator gave the party that made it. A reader holding the
	// same key can verify the stamp without trusting anything the record
	// passed through afterwards. The service store's BindStamp makes the binding.
	Key string `json:"key,omitempty"`
	MAC string `json:"mac,omitempty"`
}

const Unknown = -1

const BySelf = "self"

// ByPeerCred is the kernel answering about a unix socket peer.
const ByPeerCred = "so_peercred"

// ByUnclaimed names hop 0 of a record that reached a receiving service with no
// writer claim [LOG-I16]. It states that the writer said nothing about itself
// and asserts nothing else; it is never verified.
const ByUnclaimed = "unclaimed"

// AttrWriterClaim is set to "absent" on a record whose hop 0 the receiving
// service supplied as Unclaimed.
const AttrWriterClaim = "logging.writer_claim"

// Unclaimed is the explicit unattributed hop 0 a receiving service inserts in
// front of its own stamp when the record carries no chain at all, so that its
// stamp stays hop 1, the attestation about the writer [LOG-I1, LOG-I7].
func Unclaimed() Attestation {
	return Attestation{By: ByUnclaimed, Verified: false, Hop: 0, UID: Unknown, GID: Unknown, PID: Unknown}
}

// Claim is the writer's own description of itself: hop 0, never verified,
// recorded because almost nothing is lying and when something is, the claim is
// the evidence.
func Claim(program string) Attestation {
	host, err := os.Hostname()
	if err != nil {
		host = ""
	}
	return Attestation{
		By: BySelf, Verified: false, Hop: 0,
		Program: program, Host: host,
		UID: Unknown, GID: Unknown, PID: os.Getpid(),
	}
}

func (id Identity) Claimed() (Attestation, bool) {
	for _, a := range id {
		if a.By == BySelf && a.Hop == 0 {
			return a, true
		}
	}
	return Attestation{}, false
}

func (id Identity) By(mechanism string) (Attestation, bool) {
	for _, a := range id {
		if a.By == mechanism {
			return a, true
		}
	}
	return Attestation{}, false
}
