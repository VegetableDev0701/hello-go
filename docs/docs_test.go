// Package docs holds the project documentation and a test that keeps it honest:
// links must resolve, and the routes and commands the documents mention must
// exist in the code.
package docs

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/cli"
)

func markdownFiles(t *testing.T) []string {
	t.Helper()
	files := []string{"../README.md", "../CHANGELOG.md", "../CONTRIBUTING.md", "../SECURITY.md", "../examples/README.md"}
	more, err := filepath.Glob("*.md")
	if err != nil {
		t.Fatal(err)
	}
	return append(files, more...)
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

var linkRE = regexp.MustCompile(`\]\(([^)\s]+)\)`)

func TestEveryRelativeLinkResolves(t *testing.T) {
	for _, f := range markdownFiles(t) {
		for _, m := range linkRE.FindAllStringSubmatch(read(t, f), -1) {
			target := m[1]
			if strings.Contains(target, "://") || strings.HasPrefix(target, "#") || strings.HasPrefix(target, "mailto:") {
				continue
			}
			target, _, _ = strings.Cut(target, "#")
			if target == "" {
				continue
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(f), target)); err != nil {
				t.Errorf("%s links to %q, which does not exist", f, m[1])
			}
		}
	}
}

// routesInCode extracts "METHOD /path" patterns registered on the server's mux.
func routesInCode(t *testing.T) map[string]bool {
	t.Helper()
	src := read(t, "../server/server.go")
	re := regexp.MustCompile(`m\.Handle(?:Func)?\("([A-Z]+ /[^"]*)"`)
	out := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(src, -1) {
		out[m[1]] = true
	}
	if len(out) < 10 {
		t.Fatalf("found only %d routes in server.go; the extraction pattern is stale", len(out))
	}
	return out
}

func TestAPIDocumentListsExactlyTheServerRoutes(t *testing.T) {
	code := routesInCode(t)
	doc := read(t, "API.md")
	re := regexp.MustCompile("\\| `([A-Z]+ /[^`]*)` \\|")
	documented := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(doc, -1) {
		documented[m[1]] = true
	}
	for route := range code {
		if strings.HasPrefix(route, "HEAD ") {
			continue // covered by the GET entry
		}
		if !documented[route] {
			t.Errorf("route %q exists in server.go but is missing from docs/API.md", route)
		}
	}
	for route := range documented {
		if !code[route] {
			t.Errorf("docs/API.md documents %q, which the server does not register", route)
		}
	}
}

func TestDocumentedCommandsExist(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := cli.Run([]string{"help"}, nil, &out, &errOut); code != 0 {
		t.Fatalf("kvctl help exited %d", code)
	}
	have := map[string]bool{}
	inCommands := false
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.HasPrefix(line, "commands:") {
			inCommands = true
			continue
		}
		if inCommands {
			if f := strings.Fields(line); len(f) > 0 {
				have[f[0]] = true
			}
		}
	}
	if len(have) < 10 {
		t.Fatalf("parsed only %d commands from kvctl help", len(have))
	}

	// Only code is inspected: fenced blocks and inline code spans. Prose may
	// mention "kvctl" in a sentence without it being a command.
	fenced := regexp.MustCompile("(?s)```.*?```")
	inline := regexp.MustCompile("`[^`\\n]+`")
	comments := regexp.MustCompile(`(?m)\s#.*$`)
	// "kvctl", any number of global flags (each with an optional value), then a
	// complete lowercase word: the subcommand.
	ctl := regexp.MustCompile("(?:^|[\\s;&|(`])kvctl\\s+(?:-{1,2}[A-Za-z-]+(?:=\\S+)?\\s+(?:[^\\s-]\\S*\\s+)?)*([a-z][a-z-]*)(?:\\s|$|`)")
	var bad []string
	for _, f := range markdownFiles(t) {
		text := read(t, f)
		var code []string
		for _, block := range fenced.FindAllString(text, -1) {
			code = append(code, comments.ReplaceAllString(block, ""))
		}
		code = append(code, inline.FindAllString(fenced.ReplaceAllString(text, ""), -1)...)
		for _, c := range code {
			for _, m := range ctl.FindAllStringSubmatch(c, -1) {
				if !have[m[1]] {
					bad = append(bad, f+": kvctl "+m[1])
				}
			}
		}
	}
	sort.Strings(bad)
	if len(bad) > 0 {
		t.Errorf("documents mention kvctl commands that do not exist:\n%s", strings.Join(bad, "\n"))
	}
}

func TestEveryFlagInTheOperationsGuideExists(t *testing.T) {
	cfg := read(t, "../internal/config/config.go")
	ops := read(t, "OPERATIONS.md")
	flagRE := regexp.MustCompile("`(-[a-z][a-z-]*)`")
	known := map[string]bool{"-config": true, "-version": true}
	for _, m := range regexp.MustCompile(`"([a-z][a-z-]*)",`).FindAllStringSubmatch(cfg, -1) {
		known["-"+m[1]] = true
	}
	for _, m := range flagRE.FindAllStringSubmatch(ops, -1) {
		flag := m[1]
		if !known[flag] && !strings.HasPrefix(flag, "-tls-") {
			t.Errorf("OPERATIONS.md mentions flag %s, which kvd does not define", flag)
		}
	}
}

func TestChangelogHasAnUnreleasedSection(t *testing.T) {
	if !strings.Contains(read(t, "../CHANGELOG.md"), "## [Unreleased]") {
		t.Fatal("CHANGELOG.md lost its Unreleased section")
	}
}
