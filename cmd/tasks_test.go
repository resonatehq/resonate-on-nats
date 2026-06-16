package cmd

import (
	"testing"
)

func TestParseTaskRef(t *testing.T) {
	ok := []struct {
		in      string
		wantID  string
		wantVer int
	}{
		{"my-task:3", "my-task", 3},
		{"task:id:7", "task:id", 7},
	}
	for _, tc := range ok {
		id, ver, err := parseTaskRef(tc.in)
		if err != nil || id != tc.wantID || ver != tc.wantVer {
			t.Errorf("parseTaskRef(%q) = (%q, %d, %v), want (%q, %d, nil)",
				tc.in, id, ver, err, tc.wantID, tc.wantVer)
		}
	}
	bad := []string{"notaskref", "task:", "task:notanumber"}
	for _, s := range bad {
		if _, _, err := parseTaskRef(s); err == nil {
			t.Errorf("parseTaskRef(%q) expected error, got nil", s)
		}
	}
}
