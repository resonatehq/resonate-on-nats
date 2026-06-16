package internal

import (
	"testing"
)

func TestNatsCron(t *testing.T) {
	cases := []struct{ in, want string }{
		{"* * * * *", "0 * * * * *"},
		{"30 9 * * 1-5", "0 30 9 * * 1-5"},
		{"0 * * * * *", "0 * * * * *"},
		{"0 30 9 * * 1-5", "0 30 9 * * 1-5"},
	}
	for _, tc := range cases {
		if got := natsCron(tc.in); got != tc.want {
			t.Errorf("natsCron(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestParseCron(t *testing.T) {
	valid := []string{"* * * * *", "0 * * * * *", "30 9 * * 1-5", "0 30 9 * * 1-5"}
	for _, s := range valid {
		if _, err := parseCron(s); err != nil {
			t.Errorf("parseCron(%q) unexpected error: %v", s, err)
		}
	}
	invalid := []string{"* * * *", "* * * * * * *", "not a cron", ""}
	for _, s := range invalid {
		if _, err := parseCron(s); err == nil {
			t.Errorf("parseCron(%q) expected error, got nil", s)
		}
	}
}
