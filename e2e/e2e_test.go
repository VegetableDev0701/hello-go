// Package e2e runs the real kvd and kvctl binaries as separate processes: it
// builds them, forms a cluster, kills and restarts nodes, and drives it all
// through the command line, the way an operator would.
package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

var (
	buildOnce sync.Once
	binDir    string
	buildErr  error
)

// binaries compiles kvd and kvctl once for the whole package.
func binaries(t *testing.T) (kvd, kvctl string) {
	t.Helper()
	if testing.Short() {
		t.Skip("end-to-end tests build binaries; skipped with -short")
	}
	buildOnce.Do(func() {
		binDir, buildErr = os.MkdirTemp("", "kv-e2e-bin-")
		if buildErr != nil {
			return
		}
		for _, cmd := range []string{"kvd", "kvctl"} {
			out, err := exec.Command("go", "build", "-o", filepath.Join(binDir, cmd), "../cmd/"+cmd).CombinedOutput()
			if err != nil {
				buildErr = fmt.Errorf("building %s: %v\n%s", cmd, err, out)
				return
			}
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return filepath.Join(binDir, "kvd"), filepath.Join(binDir, "kvctl")
}

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		os.RemoveAll(binDir)
	}
	os.Exit(code)
}

type nodeProc struct {
	id     int
	cmd    *exec.Cmd
	out    *syncBuf
	done   chan error
	raft   string
	client string
	args   []string
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type procCluster struct {
	t     *testing.T
	kvd   string
	kvctl string
	dir   string
	nodes []*nodeProc
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func newProcCluster(t *testing.T, n int, extra ...string) *procCluster {
	kvd, kvctl := binaries(t)
	c := &procCluster{t: t, kvd: kvd, kvctl: kvctl, dir: t.TempDir()}
	var peers []string
	for i := 1; i <= n; i++ {
		raft, client := freeAddr(t), freeAddr(t)
		c.nodes = append(c.nodes, &nodeProc{id: i, raft: raft, client: client})
		peers = append(peers, fmt.Sprintf("%d=%s@%s", i, raft, client))
	}
	for _, np := range c.nodes {
		np.args = append([]string{
			"-id", fmt.Sprint(np.id), "-data-dir", filepath.Join(c.dir, fmt.Sprint("node", np.id)),
			"-listen-raft", np.raft, "-listen-client", np.client,
			"-peers", strings.Join(peers, ","), "-cluster-id", "e2e",
			"-tick-ms", "20", "-election-ticks", "10", "-log-level", "error", "-snapshot-every", "50",
		}, extra...)
		c.start(np)
	}
	t.Cleanup(c.killAll)
	return c
}

func (c *procCluster) start(np *nodeProc) {
	c.t.Helper()
	np.out = &syncBuf{}
	np.cmd = exec.Command(c.kvd, np.args...)
	np.cmd.Stdout, np.cmd.Stderr = np.out, np.out
	if err := np.cmd.Start(); err != nil {
		c.t.Fatalf("starting node %d: %v", np.id, err)
	}
	np.done = make(chan error, 1)
	go func() { np.done <- np.cmd.Wait() }()
}

func (c *procCluster) killAll() {
	for _, np := range c.nodes {
		if np.cmd != nil && np.cmd.ProcessState == nil {
			_ = np.cmd.Process.Kill()
			select {
			case <-np.done:
			case <-time.After(5 * time.Second):
			}
		}
	}
}

func (c *procCluster) endpoints(ids ...int) string {
	var eps []string
	for _, np := range c.nodes {
		if len(ids) == 0 {
			eps = append(eps, np.client)
			continue
		}
		for _, id := range ids {
			if np.id == id {
				eps = append(eps, np.client)
			}
		}
	}
	return strings.Join(eps, ",")
}

// ctl runs kvctl against the given endpoints and returns its exit code and output.
func (c *procCluster) ctl(endpoints string, stdin string, args ...string) (int, string, string) {
	c.t.Helper()
	full := append([]string{"-endpoints", endpoints, "-timeout", "30s"}, args...)
	cmd := exec.Command(c.kvctl, full...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		c.t.Fatalf("running kvctl: %v", err)
	}
	return code, out.String(), errOut.String()
}

func (c *procCluster) mustCtl(endpoints string, args ...string) string {
	c.t.Helper()
	code, out, errOut := c.ctl(endpoints, "", args...)
	if code != 0 {
		c.t.Fatalf("kvctl %v: exit %d\nstdout: %s\nstderr: %s\n%s", args, code, out, errOut, c.logs())
	}
	return out
}

func (c *procCluster) logs() string {
	var sb strings.Builder
	for _, np := range c.nodes {
		fmt.Fprintf(&sb, "--- node %d ---\n%s\n", np.id, np.out.String())
	}
	return sb.String()
}

// waitReady polls until a write succeeds, meaning a leader exists.
func (c *procCluster) waitReady(endpoints string) {
	c.t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		if code, _, _ := c.ctl(endpoints, "", "-timeout", "3s", "put", "e2e/ready", "1"); code == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.t.Fatalf("the cluster never became writable\n%s", c.logs())
}

func TestThreeProcessesSurviveACrash(t *testing.T) {
	c := newProcCluster(t, 3)
	c.waitReady(c.endpoints())

	for i := 0; i < 30; i++ {
		c.mustCtl(c.endpoints(), "put", fmt.Sprintf("k%02d", i), fmt.Sprintf("v%d", i))
	}
	if out := c.mustCtl(c.endpoints(), "get", "-n", "k07"); out != "v7" {
		t.Fatalf("k07 = %q", out)
	}

	// Kill node 2 the hard way: no shutdown, no flush.
	victim := c.nodes[1]
	if err := victim.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-victim.done
	for i := 30; i < 60; i++ {
		c.mustCtl(c.endpoints(1, 3), "put", fmt.Sprintf("k%02d", i), fmt.Sprintf("v%d", i))
	}

	c.start(victim)
	c.waitReady(c.endpoints())
	// The restarted node must hold everything, including what it missed. A
	// serializable read goes to it alone, so it has to have caught up.
	deadline := time.Now().Add(30 * time.Second)
	for {
		code, out, _ := c.ctl(c.endpoints(2), "", "get", "-serializable", "-n", "k59")
		if code == 0 && out == "v59" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node 2 never caught up (exit %d, %q)\n%s", code, out, c.logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
	res := c.mustCtl(c.endpoints(2), "get", "-serializable", "-prefix", "-keys-only", "k")
	if got := strings.Count(res, "\n"); got != 60 {
		t.Fatalf("node 2 serves %d keys after recovery, want 60", got)
	}
	if st := c.mustCtl(c.endpoints(), "status"); strings.Count(st, "node=") != 3 || strings.Count(st, "Leader") != 1 {
		t.Fatalf("status:\n%s", st)
	}
}

func TestGracefulShutdownOnSIGTERM(t *testing.T) {
	c := newProcCluster(t, 3)
	c.waitReady(c.endpoints())
	c.mustCtl(c.endpoints(), "put", "before-shutdown", "1")
	for _, np := range c.nodes {
		if err := np.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
	}
	for _, np := range c.nodes {
		select {
		case err := <-np.done:
			if err != nil {
				t.Fatalf("node %d did not exit cleanly: %v\n%s", np.id, err, np.out.String())
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("node %d ignored SIGTERM\n%s", np.id, np.out.String())
		}
	}
	// A full restart finds the data exactly as it was left.
	for _, np := range c.nodes {
		c.start(np)
	}
	c.waitReady(c.endpoints())
	if out := c.mustCtl(c.endpoints(), "get", "-n", "before-shutdown"); out != "1" {
		t.Fatalf("data after a full restart: %q", out)
	}
}

func TestConfigFileAndAuth(t *testing.T) {
	kvd, kvctl := binaries(t)
	dir := t.TempDir()
	raft, client := freeAddr(t), freeAddr(t)
	cfg := map[string]any{
		"node_id": 1, "data_dir": filepath.Join(dir, "data"), "cluster_id": "e2e-file",
		"raft_listen": raft, "client_listen": client,
		"peers":  []map[string]any{{"id": 1, "raft_addr": raft, "client_addr": client}},
		"tokens": map[string]string{"file-admin-token": "admin"}, "tick_ms": 20, "election_ticks": 10, "log_level": "error",
	}
	raw, _ := json.Marshal(cfg)
	path := filepath.Join(dir, "kv.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	var out syncBuf
	cmd := exec.Command(kvd, "-config", path)
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })

	run := func(token string, args ...string) (int, string) {
		full := append([]string{"-endpoints", client, "-timeout", "5s"}, args...)
		if token != "" {
			full = append([]string{"-token", token}, full...)
		}
		b, err := exec.Command(kvctl, full...).CombinedOutput()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		}
		return code, string(b)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		if code, _ := run("file-admin-token", "put", "k", "v"); code == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("single-node cluster from a config file never became writable\n%s", out.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if code, o := run("", "get", "k"); code == 0 {
		t.Fatalf("an unauthenticated read succeeded: %s", o)
	}
	if code, o := run("file-admin-token", "get", "-n", "k"); code != 0 || o != "v" {
		t.Fatalf("authenticated read: %d %q", code, o)
	}
}

func TestBadConfigurationIsRefusedWithExitCode2(t *testing.T) {
	kvd, _ := binaries(t)
	out, err := exec.Command(kvd, "-id", "0").CombinedOutput()
	ee, ok := err.(*exec.ExitError)
	if !ok || ee.ExitCode() != 2 {
		t.Fatalf("exit: %v\n%s", err, out)
	}
	for _, want := range []string{"node id", "data directory", "peer"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("the message does not mention %q:\n%s", want, out)
		}
	}
	if out, err := exec.Command(kvd, "-version").CombinedOutput(); err != nil || !strings.HasPrefix(string(out), "kvd ") {
		t.Fatalf("-version: %v %q", err, out)
	}
}

func TestLockExcludesAcrossProcesses(t *testing.T) {
	c := newProcCluster(t, 3)
	c.waitReady(c.endpoints())
	marker := filepath.Join(c.dir, "holder-started")

	holder := exec.Command(c.kvctl, "-endpoints", c.endpoints(), "lock", "-ttl", "5s", "e2e-lock", "--", "sh", "-c", "touch "+marker+" && sleep 2")
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	holderDone := make(chan error, 1)
	go func() { holderDone <- holder.Wait() }()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the lock holder never started")
		}
	}
	code, _, errOut := c.ctl(c.endpoints(), "", "lock", "-wait", "500ms", "-ttl", "5s", "e2e-lock", "--", "true")
	if code == 0 {
		t.Fatal("a second process acquired the lock while the first held it")
	}
	if !strings.Contains(errOut, "acquiring lock") {
		t.Fatalf("stderr: %q", errOut)
	}
	if err := <-holderDone; err != nil {
		t.Fatalf("the holder failed: %v", err)
	}
	if code, _, errOut := c.ctl(c.endpoints(), "", "lock", "-wait", "10s", "-ttl", "5s", "e2e-lock", "--", "true"); code != 0 {
		t.Fatalf("the lock was not released: exit %d %s", code, errOut)
	}
}

// The membership procedure documented in docs/OPERATIONS.md, run for real:
// start a fourth process that knows the cluster, add it, then remove another
// member and watch that member's process shut itself down.
func TestAddAndRemoveAMemberWithRealProcesses(t *testing.T) {
	// Warnings are on so the removed node's explanation is visible.
	c := newProcCluster(t, 3, "-log-level", "warn")
	c.waitReady(c.endpoints())
	for i := 0; i < 25; i++ {
		c.mustCtl(c.endpoints(), "put", fmt.Sprintf("pre%02d", i), "v")
	}

	// 1. Start the new node. Its -peers lists the cluster plus itself.
	raft4, client4 := freeAddr(t), freeAddr(t)
	var peers []string
	for _, np := range c.nodes {
		peers = append(peers, fmt.Sprintf("%d=%s@%s", np.id, np.raft, np.client))
	}
	peers = append(peers, fmt.Sprintf("4=%s@%s", raft4, client4))
	n4 := &nodeProc{id: 4, raft: raft4, client: client4, args: []string{
		"-id", "4", "-data-dir", filepath.Join(c.dir, "node4"), "-listen-raft", raft4, "-listen-client", client4,
		"-peers", strings.Join(peers, ","), "-cluster-id", "e2e",
		"-tick-ms", "20", "-election-ticks", "10", "-log-level", "warn", "-snapshot-every", "50",
	}}
	c.nodes = append(c.nodes, n4)
	c.start(n4)

	// 2. Ask the cluster to admit it.
	out := c.mustCtl(c.endpoints(1, 2, 3), "members", "add", "4", raft4, client4)
	if !strings.Contains(out, "4\traft="+raft4) {
		t.Fatalf("members add output:\n%s", out)
	}
	deadline := time.Now().Add(40 * time.Second)
	for {
		code, got, _ := c.ctl(c.endpoints(4), "", "get", "-serializable", "-n", "pre24")
		if code == 0 && got == "v" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the new member never caught up\n%s", c.logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
	if list := c.mustCtl(c.endpoints(1, 2, 3), "members"); strings.Count(list, "raft=") != 4 {
		t.Fatalf("members after the add:\n%s", list)
	}

	// 3. Remove node 2. Its process must notice and exit cleanly by itself.
	c.mustCtl(c.endpoints(1, 3, 4), "members", "remove", "2")
	removed := c.nodes[1]
	select {
	case err := <-removed.done:
		if err != nil {
			t.Fatalf("the removed node exited with an error: %v\n%s", err, removed.out.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("the removed node is still running\n%s", removed.out.String())
	}
	if !strings.Contains(removed.out.String(), "removed from the cluster") {
		t.Fatalf("the removed node did not say why it stopped:\n%s", removed.out.String())
	}

	// 4. The remaining three keep working and still hold all the data.
	c.mustCtl(c.endpoints(1, 3, 4), "put", "after-changes", "ok")
	if got := c.mustCtl(c.endpoints(1, 3, 4), "get", "-n", "pre00"); got != "v" {
		t.Fatalf("pre00 = %q", got)
	}
	if list := c.mustCtl(c.endpoints(1, 3, 4), "members"); strings.Count(list, "raft=") != 3 || strings.Contains(list, "\n2\t") || strings.HasPrefix(list, "2\t") {
		t.Fatalf("members after the removal:\n%s", list)
	}
}
