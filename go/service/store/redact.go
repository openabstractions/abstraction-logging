package store

import (
	"regexp"
	"sort"
	"strings"

	"github.com/openabstractions/abstraction-facade/go-core/redact"
)

// Redaction is the logging service's (LOG-S19; designs/0.9.0/logging.md
// 3.7; architect ruling C1 of 2026-11-23). The store applies it to every
// record before the record enters a memory ring or reaches the disk, and a
// debug package applies it again. Clients redact nothing.

// AttrRedacted names, comma-separated and sorted, the attribute keys whose
// values redaction replaced, and "msg" when it replaced part of the message.
const AttrRedacted = "logging.redacted"

// redactedValue replaces a secret: go-core redact's placeholder.
const redactedValue = redact.Placeholder

// privateSuffix marks an attribute that only its emitter and the person read
// (ruling O4 of 2026-11-22, LOG-P12).
const privateSuffix = ".private"

// secretWords are words a key's last segment holds anywhere when its whole
// value is a secret; secretEndings are the segment itself or its end after
// "_" (OWASP Logging Cheat Sheet). "-" reads as "_" and case does not matter.
var (
	secretWords   = []string{"password", "passwd", "passphrase", "secret"}
	secretEndings = []string{"token", "authorization", "auth", "cookie", "set_cookie", "api_key", "apikey", "access_key", "secret_key", "private_key", "signing_key", "credentials"}
)

// measurementAttrs are exact attribute keys whose value is a measurement,
// kept although the key's last segment names a secret word.
var measurementAttrs = map[string]bool{
	"gen_ai.server.time_to_first_token": true,
}

// googleKey is a Google API key, a shape go-core redact leaves to callers.
var googleKey = regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`)

// shapeHints are lower-case fragments at least one of which any text that
// redact.Values or googleKey changes contains; text with none is skipped.
var shapeHints = []string{"key", "auth", "pass", "pw", "sig", "token", "secret", "credential", "cookie", "bearer", "://", "eyj", "akia", "asia", "hf_", "sk-", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "glpat-", "xox", "aiza"}

// Redact returns r with the secrets of the service's catalogue replaced by
// "[redacted]": every value of an attribute whose key names a secret, and
// every credential shape go-core redact finds in the message, in another
// attribute's value, in the job and in the identity chain's claims. The
// replaced attribute keys, and "msg", are listed in AttrRedacted. Redaction
// replaces text and evaluates nothing (LOG-R9). A record with no secret is
// returned as it is.
func Redact(r Record) Record {
	var keys []string
	msg, changed := redactText(r.Msg)
	if changed {
		keys = append(keys, "msg")
	}
	var attrs map[string]string
	for k, v := range r.Attrs {
		if k == AttrRedacted {
			continue
		}
		next := v
		if secretKey(k) {
			if v != "" && v != redactedValue {
				next = redactedValue
			}
		} else {
			next, _ = redactText(v)
		}
		if next == v {
			continue
		}
		if attrs == nil {
			attrs = copyAttrs(r.Attrs)
		}
		attrs[k] = next
		keys = append(keys, k)
	}
	job, jobChanged := redactText(r.Job)
	identity, identityChanged := redactIdentity(r.Identity)
	if len(keys) == 0 && !jobChanged && !identityChanged {
		return r
	}
	r.Job, r.Identity = job, identity
	if len(keys) == 0 {
		return r
	}
	if attrs == nil {
		attrs = copyAttrs(r.Attrs)
	}
	sort.Strings(keys)
	attrs[AttrRedacted] = strings.Join(keys, ",")
	r.Msg, r.Attrs = msg, attrs
	return r
}

func copyAttrs(in map[string]string) map[string]string {
	out := make(map[string]string, len(in)+1)
	for k, v := range in {
		out[k] = v
	}
	return out
}

// redactIdentity redacts the text claims of each hop; a changed chain is a
// copy.
func redactIdentity(in Identity) (Identity, bool) {
	var out Identity
	for i, hop := range in {
		next := hop
		next.Program, _ = redactText(hop.Program)
		next.Host, _ = redactText(hop.Host)
		next.User, _ = redactText(hop.User)
		next.Exe, _ = redactText(hop.Exe)
		if next == hop {
			continue
		}
		if out == nil {
			out = append(Identity(nil), in...)
		}
		out[i] = next
	}
	if out == nil {
		return in, false
	}
	return out, true
}

// secretKey reports whether an attribute key names a secret. A key marked
// private is judged by the key it marks.
func secretKey(k string) bool {
	if measurementAttrs[strings.ToLower(k)] {
		return false
	}
	k = strings.TrimSuffix(strings.ToLower(k), privateSuffix)
	if i := strings.LastIndexByte(k, '.'); i >= 0 {
		k = k[i+1:]
	}
	k = strings.ReplaceAll(k, "-", "_")
	for _, word := range secretWords {
		if strings.Contains(k, word) {
			return true
		}
	}
	for _, word := range secretEndings {
		if k == word || strings.HasSuffix(k, "_"+word) {
			return true
		}
	}
	return false
}

func redactText(s string) (string, bool) {
	if len(s) < 4 {
		return s, false
	}
	lower := strings.ToLower(s)
	hinted := false
	for _, hint := range shapeHints {
		if strings.Contains(lower, hint) {
			hinted = true
			break
		}
	}
	if !hinted {
		return s, false
	}
	out := googleKey.ReplaceAllString(redact.Values(s), redactedValue)
	return out, out != s
}

// PrivateAttr reports whether an attribute key holds a private value, which
// only the record's emitter and the person read (LOG-P12).
func PrivateAttr(k string) bool { return strings.HasSuffix(k, privateSuffix) }
