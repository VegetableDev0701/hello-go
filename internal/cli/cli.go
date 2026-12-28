// Package cli implements the kvctl command line: argument parsing, the
// subcommands and their output. It takes its streams and arguments as
// parameters so it can be tested without a process.
package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/VegetableDev0701/hello-go/client"
)

// Version is printed by "kvctl version".
var Version = "dev"

// Exit codes.
const (
	ExitOK       = 0
	ExitFailure  = 1 // the operation failed, or a condition did not hold
	ExitUsage    = 2
	ExitNotFound = 3
)

// exitError carries a specific exit code out of a subcommand.
type exitError struct {
	code int
	msg  string
}

func (e *exitError) Error() string { return e.msg }

func usageErr(format string, a ...any) error {
	return &exitError{code: ExitUsage, msg: fmt.Sprintf(format, a...)}
}

// env is what a subcommand can see of the process.
type env struct {
	in     io.Reader
	out    io.Writer
	errOut io.Writer
	cl     *client.Client
	global *globalOpts
}

type globalOpts struct {
	endpoints string
	token     string
	timeout   time.Duration
	caFile    string
	insecure  bool
	json      bool
}

type command struct {
	name    string
	args    string
	summary string
	run     func(ctx context.Context, e *env, args []string) error
}

var commands []command

func init() {
	commands = []command{
		{"get", "[flags] KEY", "read a key (or a range with -prefix / -from)", cmdGet},
		{"put", "[flags] KEY [VALUE|-]", "write a key; VALUE may be read from stdin with -", cmdPut},
		{"del", "[flags] KEY", "delete a key, or a range with -prefix / -to", cmdDel},
		{"cas", "[flags] KEY EXPECTED NEW", "set KEY to NEW only if it currently holds EXPECTED", cmdCAS},
		{"watch", "[flags] [KEY]", "print changes as they happen", cmdWatch},
		{"lock", "[flags] NAME -- COMMAND [ARGS...]", "run COMMAND while holding a distributed lock", cmdLock},
		{"members", "list | add ID RAFTADDR CLIENTADDR | remove ID", "show or change the cluster membership", cmdMembers},
		{"compact", "", "compact the storage of every configured endpoint", cmdCompact},
		{"dump", "[flags]", "write every key (or a prefix) to stdout or a file as JSON lines", cmdDump},
		{"load", "[flags]", "write the records of a dump back into the cluster", cmdLoad},
		{"transfer-leader", "ID", "hand leadership to node ID", cmdTransfer},
		{"status", "[flags]", "show the status of every configured endpoint", cmdStatus},
		{"completion", "bash", "print a shell completion script (bash)", cmdCompletion},
		{"version", "", "print the version", cmdVersion},
	}
}

// Run executes kvctl and returns the process exit code.
func Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	g := &globalOpts{}
	fs := flag.NewFlagSet("kvctl", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&g.endpoints, "endpoints", envOr("KV_ENDPOINTS", "127.0.0.1:8000"), "comma-separated node addresses")
	fs.StringVar(&g.token, "token", os.Getenv("KV_TOKEN"), "bearer token")
	fs.DurationVar(&g.timeout, "timeout", 10*time.Second, "overall timeout of one command")
	fs.StringVar(&g.caFile, "ca", os.Getenv("KV_CA"), "CA bundle to trust for https endpoints")
	fs.BoolVar(&g.insecure, "insecure", false, "skip TLS certificate verification (testing only)")
	fs.BoolVar(&g.json, "json", false, "machine-readable output where supported")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printUsage(stdout)
			return ExitOK
		}
		fmt.Fprintf(stderr, "kvctl: %v\n", err)
		printUsage(stderr)
		return ExitUsage
	}
	rest := fs.Args()
	if len(rest) == 0 || rest[0] == "help" {
		printUsage(stdout)
		return ExitOK
	}
	var cmd *command
	for i := range commands {
		if commands[i].name == rest[0] {
			cmd = &commands[i]
		}
	}
	if cmd == nil {
		fmt.Fprintf(stderr, "kvctl: unknown command %q\n", rest[0])
		printUsage(stderr)
		return ExitUsage
	}
	e := &env{in: stdin, out: stdout, errOut: stderr, global: g}
	ctx, cancel := context.WithTimeout(context.Background(), g.timeout)
	defer cancel()
	if cmd.name == "lock" || cmd.name == "watch" {
		// These run until told to stop, so the timeout applies to connecting.
		ctx, cancel = signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
	}
	if cmd.name != "version" && cmd.name != "completion" {
		cl, err := newClient(g)
		if err != nil {
			fmt.Fprintf(stderr, "kvctl: %v\n", err)
			return ExitFailure
		}
		e.cl = cl
	}
	if err := cmd.run(ctx, e, rest[1:]); err != nil {
		var ee *exitError
		if errors.As(err, &ee) {
			if ee.msg != "" {
				fmt.Fprintf(stderr, "kvctl %s: %s\n", cmd.name, ee.msg)
			}
			if ee.code == ExitUsage {
				fmt.Fprintf(stderr, "usage: kvctl [global flags] %s %s\n", cmd.name, cmd.args)
			}
			return ee.code
		}
		fmt.Fprintf(stderr, "kvctl %s: %v\n", cmd.name, err)
		return ExitFailure
	}
	return ExitOK
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "usage: kvctl [global flags] COMMAND [flags] [args]")
	fmt.Fprintln(w, "\nglobal flags (also KV_ENDPOINTS, KV_TOKEN, KV_CA):")
	fmt.Fprintln(w, "  -endpoints list   comma-separated node addresses (default 127.0.0.1:8000)")
	fmt.Fprintln(w, "  -token string     bearer token")
	fmt.Fprintln(w, "  -timeout dur      overall timeout of one command (default 10s)")
	fmt.Fprintln(w, "  -ca file          CA bundle to trust for https endpoints")
	fmt.Fprintln(w, "  -insecure         skip TLS certificate verification (testing only)")
	fmt.Fprintln(w, "  -json             machine-readable output where supported")
	fmt.Fprintln(w, "\ncommands:")
	names := make([]string, 0, len(commands))
	byName := map[string]command{}
	for _, c := range commands {
		names = append(names, c.name)
		byName[c.name] = c
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "  %-16s %s\n", n, byName[n].summary)
	}
}

func newClient(g *globalOpts) (*client.Client, error) {
	cfg := client.Config{Endpoints: splitEndpoints(g.endpoints), Token: g.token, RequestTimeout: g.timeout}
	if g.caFile != "" || g.insecure {
		tc := &tls.Config{InsecureSkipVerify: g.insecure, MinVersion: tls.VersionTLS12} //nolint:gosec // opt-in flag
		if g.caFile != "" {
			pem, err := os.ReadFile(g.caFile)
			if err != nil {
				return nil, fmt.Errorf("reading -ca: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errors.New("-ca file holds no certificates")
			}
			tc.RootCAs = pool
		}
		cfg.HTTPClient = &http.Client{Transport: &http.Transport{TLSClientConfig: tc}}
		for i, e := range cfg.Endpoints {
			if !strings.Contains(e, "://") {
				cfg.Endpoints[i] = "https://" + e
			}
		}
	}
	return client.New(cfg)
}

// subFlags makes a flag set that reports errors as usage errors.
func subFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	if err := fs.Parse(args); err != nil {
		return nil, usageErr("%v", err)
	}
	return fs.Args(), nil
}

// display renders bytes for a terminal: valid text as is, anything else quoted.
func display(b []byte) string {
	if !utf8.Valid(b) {
		return strconv.Quote(string(b))
	}
	for _, r := range string(b) {
		if r < 0x20 && r != '\t' && r != '\n' || r == 0x7f {
			return strconv.Quote(string(b))
		}
	}
	return string(b)
}

// splitEndpoints splits a comma-separated address list.
func splitEndpoints(s string) []string {
	var out []string
	for _, e := range strings.Split(s, ",") {
		if e = strings.TrimSpace(e); e != "" {
			out = append(out, e)
		}
	}
	return out
}
