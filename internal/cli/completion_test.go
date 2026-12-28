package cli

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

func completionScript(t *testing.T) string {
	t.Helper()
	var out, errOut bytes.Buffer
	if code := Run([]string{"completion", "bash"}, nil, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	return out.String()
}

func TestCompletionListsEveryCommand(t *testing.T) {
	script := completionScript(t)
	for _, name := range commandNames() {
		if !strings.Contains(script, name) {
			t.Errorf("the completion script omits the %q command", name)
		}
	}
	if !strings.Contains(script, "complete -F _kvctl_complete kvctl") {
		t.Fatal("the script does not register itself")
	}
}

func TestCompletionNeedsNoCluster(t *testing.T) {
	// No endpoint is reachable here, yet the command succeeds: it never connects.
	var out, errOut bytes.Buffer
	code := Run([]string{"-endpoints", "127.0.0.1:1", "completion", "bash"}, nil, &out, &errOut)
	if code != 0 || out.Len() == 0 {
		t.Fatalf("exit %d, %d bytes, stderr %q", code, out.Len(), errOut.String())
	}
}

func TestCompletionRejectsOtherShells(t *testing.T) {
	var out, errOut bytes.Buffer
	for _, args := range [][]string{{"completion"}, {"completion", "zsh"}, {"completion", "bash", "extra"}} {
		if code := Run(args, nil, &out, &errOut); code != ExitUsage {
			t.Errorf("%v: exit %d, want a usage error", args, code)
		}
	}
}

// complete runs the generated script in a real bash and returns what it would offer.
func complete(t *testing.T, script string, words ...string) []string {
	t.Helper()
	quoted := make([]string, len(words))
	for i, w := range words {
		quoted[i] = "'" + w + "'"
	}
	prog := script + "\nCOMP_WORDS=(" + strings.Join(quoted, " ") + ")\nCOMP_CWORD=$((${#COMP_WORDS[@]} - 1))\n_kvctl_complete\necho \"${COMPREPLY[@]}\"\n"
	out, err := exec.Command("bash", "-c", prog).CombinedOutput()
	if err != nil {
		t.Fatalf("bash failed: %v\n%s", err, out)
	}
	return strings.Fields(string(out))
}

func TestCompletionBehavesInRealBash(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash is not installed")
	}
	script := completionScript(t)
	if out, err := exec.Command("bash", "-n", "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("the script has a syntax error: %v\n%s", err, out)
	}
	cases := []struct {
		words []string
		want  string
	}{
		{[]string{"kvctl", "ge"}, "get"},
		{[]string{"kvctl", "wa"}, "watch"},
		{[]string{"kvctl", "-endpoints", "a:1", "tr"}, "transfer-leader"}, // a flag's value is not the command
		{[]string{"kvctl", "-timeout", "5s", "-json", "du"}, "dump"},
		{[]string{"kvctl", "members", "a"}, "add"},
		{[]string{"kvctl", "members", "re"}, "remove"},
		{[]string{"kvctl", "-en"}, "-endpoints"},
		{[]string{"kvctl", "completion", "b"}, "bash"},
	}
	for _, c := range cases {
		got := complete(t, script, c.words...)
		if len(got) != 1 || got[0] != c.want {
			t.Errorf("completing %v offered %v, want [%s]", c.words, got, c.want)
		}
	}
	// Several commands share a first letter: all of them, and only them, are offered.
	if got := complete(t, script, "kvctl", "c"); strings.Join(got, " ") != "cas compact completion" {
		t.Errorf("completing %q offered %v, want [cas compact completion]", "c", got)
	}
}
