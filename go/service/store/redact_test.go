package store

import (
	"encoding/json"

	"path/filepath"
	"strings"
	"testing"
)

func TestRedactReplacesCatalogueKeysAndCredentialShapes(t *testing.T) {
	in := Record{Schema: 1, Msg: "GET with Authorization: Bearer abcdefghijklmnop and password=letmein123",
		Attrs: map[string]string{
			"password": "p", "db.Password": "x", "http.request.header.authorization": "Basic Zm9vOmJhcg==",
			"x-api-key": "k", "session_token.private": "t", "client_secret": "s", "cookie": "c=1",
			"note": "uses ghp_ABCDEFGHIJKLMNOPQRSTUVEXAMPLE and AKIAIOSFODNN7EXAMPLE",
			// Not secrets: token counts and names of credentials.
			"tokens_in": "12", "gen_ai.usage.input_tokens": "12", "credential": "huggingface", "secret.name": "hf",
			"logging.context": "before_error", "logging.note": "Bearer abcdefghijklmnop",
			"env": "DB_PASSWORD=hunter2hunter2", "aws_secret_access_key": "wJalrXUtnFEMI",
			"call_record": `{"args":"password=\"abcdefgh\"","a":"see x://foo:","b":"bar@baz"}`,
		}}
	out := Redact(in)
	for _, k := range []string{"password", "db.Password", "http.request.header.authorization", "x-api-key", "session_token.private", "client_secret", "cookie"} {
		if out.Attrs[k] != redactedValue {
			t.Errorf("%s = %q", k, out.Attrs[k])
		}
	}
	if strings.Contains(out.Attrs["note"], "ABCDEFGHIJKLMNOPQRSTUVEXAMPLE") || strings.Contains(out.Attrs["note"], "AKIA") {
		t.Errorf("note %q", out.Attrs["note"])
	}
	if strings.Contains(out.Msg, "abcdefghijklmnop") || strings.Contains(out.Msg, "letmein123") || !strings.Contains(out.Msg, "[redacted]") {
		t.Errorf("msg %q", out.Msg)
	}
	for _, k := range []string{"env", "logging.note"} {
		if strings.Contains(out.Attrs[k], "hunter2") || strings.Contains(out.Attrs[k], "abcdefghijklmnop") {
			t.Errorf("%s = %q", k, out.Attrs[k])
		}
	}
	if out.Attrs["aws_secret_access_key"] != redactedValue {
		t.Errorf("aws_secret_access_key = %q", out.Attrs["aws_secret_access_key"])
	}
	if call := out.Attrs["call_record"]; !json.Valid([]byte(call)) || strings.Contains(call, "abcdefgh") || !strings.Contains(call, `"b":"bar@baz"`) {
		t.Errorf("call_record = %q", call)
	}
	for _, k := range []string{"tokens_in", "gen_ai.usage.input_tokens", "credential", "secret.name", "logging.context"} {
		if out.Attrs[k] != in.Attrs[k] {
			t.Errorf("%s changed to %q", k, out.Attrs[k])
		}
	}
	if got := out.Attrs[AttrRedacted]; got != "aws_secret_access_key,call_record,client_secret,cookie,db.Password,env,http.request.header.authorization,logging.note,msg,note,password,session_token.private,x-api-key" {
		t.Errorf("redacted keys %q", got)
	}
	if in.Attrs["password"] != "p" {
		t.Error("the caller's record changed")
	}
	if again := Redact(out); again.Msg != out.Msg || again.Attrs[AttrRedacted] != out.Attrs[AttrRedacted] {
		t.Errorf("redaction is not idempotent: %+v", again)
	}
	plain := Record{Schema: 1, Msg: "loaded 12 tokens in 3 ms", Attrs: map[string]string{"model": "qwen"}}
	if got := Redact(plain); got.Attrs[AttrRedacted] != "" || got.Msg != plain.Msg {
		t.Errorf("a record with no secret changed: %+v", got)
	}
}

// The runtime's own records are redacted on the direct write path too.
func TestRedactionCoversTheRuntimesDirectWrites(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	out, err := WithEmitter(s, tierEmitter(t, "runtime"))
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Write(Record{Schema: 1, Msg: "provider started", Attrs: map[string]string{"api_key": "sk-proj-0123456789abcdefghij"}}); err != nil {
		t.Fatal(err)
	}
	for _, row := range allRows(t, s) {
		if row.Record.Attrs["api_key"] != redactedValue {
			t.Fatalf("stored %+v", row.Record.Attrs)
		}
	}
	for _, m := range s.ReadMemory(MemoryQuery{Limit: 10}).Records {
		if m.Record.Attrs["api_key"] != redactedValue {
			t.Fatalf("ring %+v", m.Record.Attrs)
		}
	}
}

// A speed measurement keeps its number on the write path; a secret under a
// token name stays redacted even when its value reads as a number.
func TestRedactionKeepsSpeedMeasurements(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	out, err := WithEmitter(s, tierEmitter(t, "runtime"))
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Write(Record{Schema: 1, Msg: "model call", Attrs: map[string]string{
		"gen_ai.server.time_to_first_token": "0.014",
		"token":                             "12345",
		"access_token":                      "67890",
		"api_token":                         "24680",
	}}); err != nil {
		t.Fatal(err)
	}
	for _, row := range allRows(t, s) {
		if row.Record.Attrs["gen_ai.server.time_to_first_token"] != "0.014" {
			t.Fatalf("stored %+v", row.Record.Attrs)
		}
		for _, k := range []string{"token", "access_token", "api_token"} {
			if row.Record.Attrs[k] != redactedValue {
				t.Fatalf("%s stored %+v", k, row.Record.Attrs)
			}
		}
	}
	for _, m := range s.ReadMemory(MemoryQuery{Limit: 10}).Records {
		if m.Record.Attrs["gen_ai.server.time_to_first_token"] != "0.014" {
			t.Fatalf("ring %+v", m.Record.Attrs)
		}
		for _, k := range []string{"token", "access_token", "api_token"} {
			if m.Record.Attrs[k] != redactedValue {
				t.Fatalf("ring %s %+v", k, m.Record.Attrs)
			}
		}
	}
}
