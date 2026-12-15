package store

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// A record of one full request frame, 63 fields of 16 KB, of each input
// that was slowest for redaction, costs well under a second of work.
func TestRedactOfAFullFrameOfWorstInputIsQuick(t *testing.T) {
	for _, unit := range []string{"-pw", " -pw", "pw=", "token ", "a"} {
		field := strings.Repeat(unit, 16384/len(unit))
		r := Record{Msg: field, Attrs: map[string]string{}}
		for i := 1; i < 63; i++ {
			r.Attrs["a"+strconv.Itoa(i)] = field
		}
		at := time.Now()
		Redact(r)
		took := time.Since(at)
		t.Logf("%q: %v", unit, took)
		if took > 250*time.Millisecond {
			t.Errorf("%q: a full frame took %v", unit, took)
		}
	}
}
