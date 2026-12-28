package main

import "testing"

func TestRunRejectsBadFlags(t *testing.T) {
	if code := run([]string{"-bogus"}); code != 2 {
		t.Fatalf("unknown flag: exit %d", code)
	}
	if code := run([]string{"-workload", "explode", "-local", "1", "-n", "5"}); code != 1 {
		t.Fatalf("unknown workload: exit %d", code)
	}
}

func TestRunAgainstALocalCluster(t *testing.T) {
	if code := run([]string{"-local", "1", "-workload", "fill", "-n", "30", "-c", "2", "-json"}); code != 0 {
		t.Fatalf("exit %d", code)
	}
}
