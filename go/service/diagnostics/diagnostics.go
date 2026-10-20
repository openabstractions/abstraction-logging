// Package diagnostics gives OA's own services and providers their slog
// handler: the installed runtime's logging service when it resolves, the
// process's standard error otherwise. It is service-only; applications adopt
// logging through the logging package's generated adoption names.
package diagnostics

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	logging "github.com/openabstractions/abstraction-logging/go"
)

// ResolveDiagnostics resolves a native provider's handler within two seconds
// using its supplied resolver. Production callers pass logging.Resolve to
// select the authenticated installed runtime. A resolution failure keeps the
// caller's explicit stderr text diagnostics. The returned closer drains an
// adopted handler once within five seconds and reports shutdown errors to
// stderr.
func ResolveDiagnostics(program string, stderr io.Writer, resolve func(context.Context, string) (*logging.Handler, error)) (slog.Handler, func()) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if handler, err := resolve(ctx, program); err == nil {
		var once sync.Once
		return handler, func() {
			once.Do(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, err := handler.Close(ctx); err != nil {
					//unchecked: shutdown failure is already reported; stderr has no further diagnostic channel
					fmt.Fprintln(stderr, "logging shutdown:", err)
				}
			})
		}
	}
	// A private value stays out of the standard-error lines (LOG-P12).
	return slog.NewTextHandler(stderr, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if strings.HasSuffix(a.Key, ".private") {
			return slog.Attr{}
		}
		return a
	}}), func() {}
}
