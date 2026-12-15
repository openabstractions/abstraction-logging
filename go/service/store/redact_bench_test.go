package store

import "testing"

// benchRecords are record shapes OA writes: a request line, an engine line
// with a model path, a usage line with token counts, a question record and
// a refusal naming a header.
var benchRecords = []Record{
	{Msg: "http request", Attrs: map[string]string{"http.method": "POST", "http.route": "/v1/chat/completions", "http.status": "200", "duration_ms": "412"}},
	{Msg: "engine loaded C:/models/Qwen2.5-Coder-32B-Instruct-Q4_K_M.gguf in 3.2 s", Attrs: map[string]string{"engine": "llama.cpp", "gpu": "AMD Radeon"}},
	{Msg: "usage", Attrs: map[string]string{"gen_ai.usage.input_tokens": "1200", "gen_ai.usage.output_tokens": "340", "max_tokens": "4096", "gen_ai.server.time_to_first_token": "0.31"}},
	{Msg: "pending", Attrs: map[string]string{"question.key": "download.reach", "request.key": "reach", "app.name": "OpenCode"}},
	{Msg: "provider refused: Authorization header missing", Attrs: map[string]string{"provider": "hosted", "status": "401"}},
}

func BenchmarkRedactRecordShapes(b *testing.B) {
	for b.Loop() {
		for _, r := range benchRecords {
			Redact(r)
		}
	}
}
