package main

import "testing"

func TestFindConfigArg(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{nil, ""},
		{[]string{"-id", "1"}, ""},
		{[]string{"-config", "a.json"}, "a.json"},
		{[]string{"--config", "b.json", "-id", "2"}, "b.json"},
		{[]string{"-id", "1", "-config=c.json"}, "c.json"},
		{[]string{"--config=d.json"}, "d.json"},
		{[]string{"-config"}, ""},
	}
	for _, c := range cases {
		if got := findConfigArg(c.args); got != c.want {
			t.Errorf("findConfigArg(%v) = %q, want %q", c.args, got, c.want)
		}
	}
}

func TestRunRejectsBadInput(t *testing.T) {
	if code := run([]string{"-id", "0"}); code != 2 {
		t.Fatalf("invalid config exit code = %d", code)
	}
	if code := run([]string{"-config", "/nonexistent/kv.json"}); code != 2 {
		t.Fatalf("missing config file exit code = %d", code)
	}
	if code := run([]string{"-bogus-flag"}); code != 2 {
		t.Fatalf("unknown flag exit code = %d", code)
	}
	if code := run([]string{"-peers", "garbage"}); code != 2 {
		t.Fatalf("bad -peers exit code = %d", code)
	}
	if code := run([]string{"-version"}); code != 0 {
		t.Fatalf("-version exit code = %d", code)
	}
}
