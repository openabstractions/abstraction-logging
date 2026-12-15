package service

import (
	"testing"

	"github.com/openabstractions/abstraction-facade/go-core/redact/redacttest"
)

func TestSourceFieldsFollowTheOneCatalogue(t *testing.T) {
	attrs := map[string]string{"gen_ai.usage.input_tokens": "12", "max_tokens": "4096"}
	for _, name := range redacttest.SecretNames {
		attrs[name] = redacttest.NameValue
	}
	for _, name := range redacttest.OrdinaryNames {
		attrs[name] = "ordinary"
	}
	got := withoutSensitiveFields(attrs)
	for _, name := range redacttest.SecretNames {
		if _, kept := got[name]; kept {
			t.Errorf("secret field %q kept", name)
		}
	}
	for _, name := range append(redacttest.OrdinaryNames, "gen_ai.usage.input_tokens", "max_tokens") {
		if _, kept := got[name]; !kept {
			t.Errorf("ordinary field %q dropped", name)
		}
	}
}
