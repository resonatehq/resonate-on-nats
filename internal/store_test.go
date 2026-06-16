package internal

import (
	"strings"
	"testing"
)

func TestKvKey(t *testing.T) {
	cases := []string{"", "default", "some/origin", "a.b.c", "über", strings.Repeat("x", 4095)}
	for _, origin := range cases {
		k := kvKey(origin)
		if strings.ContainsAny(k, "= \t\n") {
			t.Errorf("invalid KV key for %q: %q", origin, k)
		}
		if k == DebugKey {
			t.Errorf("collision with DebugKey for origin %q", origin)
		}
		if kvKey(origin) != k {
			t.Errorf("kvKey not stable for %q", origin)
		}
	}
}
