package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
	"github.com/VegetableDev0701/hello-go/server"
)

type runner struct {
	t         *testing.T
	endpoints string
	token     string
}

func newRunner(t *testing.T, c *testcluster.Cluster) *runner {
	return &runner{t: t, endpoints: strings.Join(c.Endpoints(), ",")}
}

// run executes kvctl and returns its exit code and output.
func (r *runner) run(stdin string, args ...string) (int, string, string) {
	r.t.Helper()
	full := []string{"-endpoints", r.endpoints, "-timeout", "20s"}
	if r.token != "" {
		full = append(full, "-token", r.token)
	}
	full = append(full, args...)
	var out, errOut bytes.Buffer
	code := Run(full, strings.NewReader(stdin), &out, &errOut)
	return code, out.String(), errOut.String()
}

func (r *runner) ok(args ...string) string {
	r.t.Helper()
	code, out, errOut := r.run("", args...)
	if code != 0 {
		r.t.Fatalf("kvctl %v: exit %d\nstdout: %s\nstderr: %s", args, code, out, errOut)
	}
	return out
}

func TestPutAndGet(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	if out := r.ok("put", "greeting", "hello"); !strings.HasPrefix(out, "OK revision=") {
		t.Fatalf("put output %q", out)
	}
	if out := r.ok("get", "greeting"); out != "hello\n" {
		t.Fatalf("get output %q", out)
	}
	if out := r.ok("get", "-n", "greeting"); out != "hello" {
		t.Fatalf("get -n output %q", out)
	}
	code, _, errOut := r.run("", "get", "nothing-here")
	if code != ExitNotFound || !strings.Contains(errOut, "not found") {
		t.Fatalf("missing key: exit %d, stderr %q", code, errOut)
	}
}

func TestPutValueSources(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	if code, _, e := r.run("from stdin\nline two", "put", "stdin-key", "-"); code != 0 {
		t.Fatalf("stdin put: %d %s", code, e)
	}
	if out := r.ok("get", "-n", "stdin-key"); out != "from stdin\nline two" {
		t.Fatalf("stdin value %q", out)
	}
	file := filepath.Join(t.TempDir(), "v.bin")
	if err := os.WriteFile(file, []byte{0, 1, 2, 'x'}, 0o600); err != nil {
		t.Fatal(err)
	}
	r.ok("put", "-file", file, "file-key")
	if out := r.ok("get", "-n", "file-key"); out != "\x00\x01\x02x" {
		t.Fatalf("file value %q", out)
	}
}

func TestPutConditions(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	r.ok("put", "-if-absent", "once", "1")
	code, _, errOut := r.run("", "put", "-if-absent", "once", "2")
	if code != ExitFailure || !strings.Contains(errOut, "precondition") {
		t.Fatalf("second -if-absent: exit %d, stderr %q", code, errOut)
	}
	if out := r.ok("get", "once"); out != "1\n" {
		t.Fatalf("value changed to %q", out)
	}
	if code, _, _ := r.run("", "put", "-if-revision", "999999", "once", "3"); code != ExitFailure {
		t.Fatalf("stale -if-revision: exit %d", code)
	}
	if code, _, _ := r.run("", "put", "-if-revision", "abc", "once", "3"); code != ExitUsage {
		t.Fatalf("bad -if-revision: exit %d", code)
	}
}

func TestTTL(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	r.ok("put", "-ttl", "150ms", "temp", "v")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if code, _, _ := r.run("", "get", "temp"); code == ExitNotFound {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("the key never expired")
}

func TestRangeReads(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	for i := 0; i < 8; i++ {
		r.ok("put", fmt.Sprintf("cfg/%d", i), fmt.Sprintf("v%d", i))
	}
	r.ok("put", "other", "x")
	out := r.ok("get", "-prefix", "cfg/")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 8 || lines[0] != "cfg/0\tv0" {
		t.Fatalf("prefix output:\n%s", out)
	}
	if out := r.ok("get", "-prefix", "-keys-only", "-limit", "3", "cfg/"); out != "cfg/0\ncfg/1\ncfg/2\n" {
		t.Fatalf("keys-only limited output %q", out)
	}
	if out := r.ok("get", "-from", "cfg/3", "-to", "cfg/5"); out != "cfg/3\tv3\ncfg/4\tv4\n" {
		t.Fatalf("range output %q", out)
	}
	var parsed struct {
		KVs []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"kvs"`
	}
	code, jout, _ := r.run("", "-json", "get", "-prefix", "cfg/")
	if code != 0 || json.Unmarshal([]byte(jout), &parsed) != nil || len(parsed.KVs) != 8 {
		t.Fatalf("json output: %d %s", code, jout)
	}
}

func TestMetaAndJSONForASingleKey(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	r.ok("put", "k", "v")
	code, out, errOut := r.run("", "get", "-meta", "k")
	if code != 0 || out != "v\n" || !strings.Contains(errOut, "mod_revision=") {
		t.Fatalf("-meta: %d %q %q", code, out, errOut)
	}
	_, jout, _ := r.run("", "-json", "get", "k")
	var m map[string]any
	if json.Unmarshal([]byte(jout), &m) != nil || m["value"] != "v" || m["mod_revision"] == nil {
		t.Fatalf("json: %s", jout)
	}
}

func TestBinaryValuesAreQuotedInListings(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	r.run("\x00\xff\x01", "put", "bin/key", "-")
	out := r.ok("get", "-prefix", "bin/")
	if !strings.Contains(out, `"\x00\xff\x01"`) {
		t.Fatalf("binary value not quoted: %q", out)
	}
}

func TestDelete(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	r.ok("put", "a", "1")
	if out := r.ok("del", "a"); out != "1\n" {
		t.Fatalf("del output %q", out)
	}
	if code, out, _ := r.run("", "del", "a"); code != ExitNotFound || out != "0\n" {
		t.Fatalf("deleting a missing key: %d %q", code, out)
	}
	for i := 0; i < 6; i++ {
		r.ok("put", fmt.Sprintf("tmp/%d", i), "x")
	}
	if out := r.ok("del", "-to", "tmp/3", "tmp/0"); out != "3\n" {
		t.Fatalf("range delete output %q", out)
	}
	if out := r.ok("del", "-prefix", "tmp/"); out != "3\n" {
		t.Fatalf("prefix delete output %q", out)
	}
}

func TestCompareAndSwap(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	r.ok("put", "state", "idle")
	if out := r.ok("cas", "state", "idle", "running"); !strings.HasPrefix(out, "OK") {
		t.Fatalf("cas output %q", out)
	}
	code, out, _ := r.run("", "cas", "state", "idle", "stopped")
	if code != ExitFailure || out != "FAILED\n" {
		t.Fatalf("losing cas: %d %q", code, out)
	}
	if out := r.ok("get", "state"); out != "running\n" {
		t.Fatalf("state = %q", out)
	}
}

func TestWatchPrintsEvents(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	var out string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		code, o, e := r.run("", "watch", "-prefix", "-count", "2", "w/")
		if code != 0 {
			t.Errorf("watch exit %d: %s", code, e)
		}
		out = o
	}()
	time.Sleep(300 * time.Millisecond) // let the watch attach
	r.ok("put", "w/a", "1")
	r.ok("del", "w/a")
	wg.Wait()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "put\tw/a\t1\t") || !strings.HasPrefix(lines[1], "delete\tw/a\t") {
		t.Fatalf("watch output:\n%s", out)
	}
}

func TestLockRunsTheCommandAndPropagatesItsExitCode(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	code, out, errOut := r.run("", "lock", "-ttl", "2s", "job", "--", "sh", "-c", `echo "token=$KV_LOCK_TOKEN name=$KV_LOCK_NAME"`)
	if code != 0 || !strings.Contains(out, "name=job") || strings.Contains(out, "token=\n") || !strings.Contains(errOut, "acquired lock") {
		t.Fatalf("lock: %d\nstdout %q\nstderr %q", code, out, errOut)
	}
	code, _, _ = r.run("", "lock", "-ttl", "2s", "job", "--", "sh", "-c", "exit 7")
	if code != 7 {
		t.Fatalf("exit code %d, want the command's 7", code)
	}
	// The lock was released after both runs.
	if code, _, _ := r.run("", "lock", "-wait", "2s", "-ttl", "2s", "job", "--", "true"); code != 0 {
		t.Fatalf("lock still held after the command finished: exit %d", code)
	}
}

func TestLockExcludesAnotherInvocation(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	started := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		dir := t.TempDir()
		marker := filepath.Join(dir, "started")
		go func() {
			for {
				if _, err := os.Stat(marker); err == nil {
					close(started)
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
		r.run("", "lock", "-ttl", "3s", "exclusive", "--", "sh", "-c", "touch "+marker+" && sleep 1.2")
	}()
	<-started
	code, _, errOut := r.run("", "lock", "-wait", "400ms", "-ttl", "3s", "exclusive", "--", "true")
	if code == 0 {
		t.Fatal("a second invocation got the lock while the first still held it")
	}
	if !strings.Contains(errOut, "acquiring lock") {
		t.Fatalf("stderr %q", errOut)
	}
	<-finished
	if code, _, e := r.run("", "lock", "-wait", "3s", "-ttl", "3s", "exclusive", "--", "true"); code != 0 {
		t.Fatalf("lock not available after release: %d %s", code, e)
	}
}

func TestMembersAndStatus(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	r := newRunner(t, c)
	out := r.ok("members")
	if strings.Count(out, "\n") != 3 || strings.Count(out, "leader") != 1 {
		t.Fatalf("members output:\n%s", out)
	}
	out = r.ok("members", "add", "9", "raft-9", "127.0.0.1:1")
	if !strings.Contains(out, "9\traft=raft-9") {
		t.Fatalf("add output:\n%s", out)
	}
	if out = r.ok("members", "remove", "9"); strings.Contains(out, "raft-9") {
		t.Fatalf("remove output:\n%s", out)
	}
	st := r.ok("status")
	if strings.Count(st, "node=") != 3 || strings.Count(st, "Leader") != 1 {
		t.Fatalf("status output:\n%s", st)
	}
	c.Kill(c.Follower().ID)
	code, st, _ := r.run("", "status")
	if code != ExitFailure || !strings.Contains(st, "unreachable") {
		t.Fatalf("status with a node down: %d\n%s", code, st)
	}
}

func TestTransferLeader(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	r := newRunner(t, c)
	target := c.Follower().ID
	if out := r.ok("transfer-leader", fmt.Sprint(target)); !strings.Contains(out, fmt.Sprintf("node %d", target)) {
		t.Fatalf("output %q", out)
	}
	if l := c.WaitLeader(); l.ID != target {
		t.Fatalf("leader is %d, want %d", l.ID, target)
	}
}

func TestUsageErrors(t *testing.T) {
	r := newRunner(t, testcluster.New(t, testcluster.Options{}))
	cases := map[string][]string{
		"unknown command":       {"explode"},
		"get without key":       {"get"},
		"put without value":     {"put", "k"},
		"put value and file":    {"put", "-file", "x", "k", "v"},
		"del two keys":          {"del", "a", "b"},
		"cas missing args":      {"cas", "k", "a"},
		"lock without command":  {"lock", "name"},
		"members add short":     {"members", "add", "1"},
		"members unknown sub":   {"members", "frobnicate"},
		"members remove bad id": {"members", "remove", "zero"},
		"transfer without id":   {"transfer-leader"},
		"transfer with bad id":  {"transfer-leader", "-3"},
		"get with unknown flag": {"get", "-bogus", "k"},
		"prefix with two keys":  {"get", "-prefix", "a", "b"},
	}
	for name, args := range cases {
		if code, _, errOut := r.run("", args...); code != ExitUsage || errOut == "" {
			t.Errorf("%s: exit %d, stderr %q", name, code, errOut)
		}
	}
}

func TestHelpAndVersion(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := Run(nil, nil, &out, &errOut); code != 0 || !strings.Contains(out.String(), "commands:") {
		t.Fatalf("no args: %d %q", code, out.String())
	}
	out.Reset()
	if code := Run([]string{"help"}, nil, &out, &errOut); code != 0 || !strings.Contains(out.String(), "transfer-leader") {
		t.Fatalf("help: %d", code)
	}
	out.Reset()
	if code := Run([]string{"version"}, nil, &out, &errOut); code != 0 || !strings.HasPrefix(out.String(), "kvctl ") {
		t.Fatalf("version: %d %q", code, out.String())
	}
	if code := Run([]string{"-nonsense"}, nil, &out, &errOut); code != ExitUsage {
		t.Fatalf("bad global flag: %d", code)
	}
}

func TestAuthTokens(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{Tokens: map[string]server.Role{"secret-token": server.RoleAdmin}})
	r := newRunner(t, c)
	r.endpoints = strings.Join(c.Endpoints(), ",")
	if code, _, _ := r.run("", "-timeout", "2s", "get", "k"); code == 0 || code == ExitNotFound {
		t.Fatalf("an unauthenticated read worked: exit %d", code)
	}
	r.token = "secret-token"
	r.ok("put", "k", "v")
	if out := r.ok("get", "k"); out != "v\n" {
		t.Fatalf("authenticated get: %q", out)
	}
}

func TestUnreachableCluster(t *testing.T) {
	var out, errOut bytes.Buffer
	code := Run([]string{"-endpoints", "127.0.0.1:1", "-timeout", "2s", "get", "k"}, nil, &out, &errOut)
	if code != ExitFailure || errOut.Len() == 0 {
		t.Fatalf("exit %d, stderr %q", code, errOut.String())
	}
}

func TestDisplayQuotesUnprintableBytes(t *testing.T) {
	cases := map[string]string{
		"plain":          "plain",
		"tab\tseparated": "tab\tseparated",
		"ünïcode":        "ünïcode",
		"\x00nul":        `"\x00nul"`,
		"bad\xffutf":     `"bad\xffutf"`,
		"del\x7f":        `"del\x7f"`,
	}
	for in, want := range cases {
		if got := display([]byte(in)); got != want {
			t.Errorf("display(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestDumpAndLoadThroughTheCLI(t *testing.T) {
	src := newRunner(t, testcluster.New(t, testcluster.Options{}))
	dst := newRunner(t, testcluster.New(t, testcluster.Options{}))
	for i := 0; i < 30; i++ {
		src.ok("put", fmt.Sprintf("cfg/%02d", i), fmt.Sprintf("v%d", i))
	}
	src.ok("put", "other", "x")

	code, dump, errOut := src.run("", "dump", "-prefix", "cfg/")
	if code != 0 || strings.Count(dump, "\n") != 30 || !strings.Contains(errOut, "dumped 30 keys") {
		t.Fatalf("dump: %d lines=%d stderr=%q", code, strings.Count(dump, "\n"), errOut)
	}
	code, out, errOut := dst.run(dump, "load", "-batch", "7")
	if code != 0 || out != "loaded 30 keys\n" {
		t.Fatalf("load: %d %q %q", code, out, errOut)
	}
	if got := dst.ok("get", "-n", "cfg/17"); got != "v17" {
		t.Fatalf("cfg/17 = %q", got)
	}
	if code, _, _ := dst.run("", "get", "other"); code != ExitNotFound {
		t.Fatal("a key outside the dumped prefix was copied")
	}

	file := filepath.Join(t.TempDir(), "all.jsonl")
	src.ok("dump", "-o", file)
	data, err := os.ReadFile(file)
	if err != nil || strings.Count(string(data), "\n") != 31 {
		t.Fatalf("dump file: %d lines, %v", strings.Count(string(data), "\n"), err)
	}
	third := newRunner(t, testcluster.New(t, testcluster.Options{}))
	third.ok("load", "-i", file)
	if got := third.ok("get", "-n", "other"); got != "x" {
		t.Fatalf("other = %q after loading from a file", got)
	}
	if code, _, _ := third.run("garbage\n", "load"); code != ExitFailure {
		t.Fatalf("loading garbage: exit %d", code)
	}
	if code, _, _ := third.run("", "dump", "extra"); code != ExitUsage {
		t.Fatalf("dump with an argument: exit %d", code)
	}
}

func TestCompactCommand(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	r := newRunner(t, c)
	for i := 0; i < 40; i++ {
		r.ok("put", fmt.Sprintf("k%02d", i), strings.Repeat("v", 100))
	}
	out := r.ok("compact")
	if strings.Count(out, "compacted in") != 3 || !strings.Contains(out, "sstable bytes=") {
		t.Fatalf("compact output:\n%s", out)
	}
	if got := r.ok("get", "-n", "k07"); got != strings.Repeat("v", 100) {
		t.Fatalf("data changed by compaction: %q", got)
	}
	c.Kill(c.Follower().ID)
	code, out, _ := r.run("", "compact")
	if code != ExitFailure || !strings.Contains(out, "failed") {
		t.Fatalf("compact with a node down: %d\n%s", code, out)
	}
}
