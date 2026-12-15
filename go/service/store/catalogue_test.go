package store

import (
	"strings"
	"testing"

	"github.com/openabstractions/abstraction-facade/go-core/redact/redacttest"
)

func TestStoreRedactsTheWholeCatalogue(t *testing.T) {
	for _, name := range redacttest.SecretNames {
		got := Redact(Record{Msg: "m", Attrs: map[string]string{name: redacttest.NameValue}})
		if got.Attrs[name] != redactedValue {
			t.Errorf("attribute %q kept %q", name, got.Attrs[name])
		}
	}
	for _, name := range redacttest.OrdinaryNames {
		got := Redact(Record{Msg: "m", Attrs: map[string]string{name: "ordinary value"}})
		if got.Attrs[name] != "ordinary value" {
			t.Errorf("attribute %q became %q", name, got.Attrs[name])
		}
	}
	for _, line := range redacttest.Shapes() {
		got := Redact(Record{Msg: line, Attrs: map[string]string{"detail": line}})
		if !strings.Contains(got.Msg, redactedValue) || !strings.Contains(got.Attrs["detail"], redactedValue) || strings.Contains(got.Msg+got.Attrs["detail"], redacttest.GoogleKey) {
			t.Errorf("%q -> %q / %q", line, got.Msg, got.Attrs["detail"])
		}
	}
}
