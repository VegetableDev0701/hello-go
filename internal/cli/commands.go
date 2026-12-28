package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
)

func cmdVersion(_ context.Context, e *env, _ []string) error {
	fmt.Fprintln(e.out, "kvctl", Version)
	return nil
}

func cmdGet(ctx context.Context, e *env, args []string) error {
	fs := subFlags("get")
	prefix := fs.Bool("prefix", false, "treat KEY as a prefix and list every key under it")
	from := fs.String("from", "", "list keys from this one on (exclusive of -to)")
	to := fs.String("to", "", "upper bound for -from (exclusive)")
	limit := fs.Int("limit", 0, "maximum number of keys to list")
	keysOnly := fs.Bool("keys-only", false, "list keys without values")
	serial := fs.Bool("serializable", false, "allow a possibly stale read from any node")
	meta := fs.Bool("meta", false, "also print revisions")
	noNL := fs.Bool("n", false, "do not print a trailing newline after a single value")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	var opts []client.GetOption
	if *serial {
		opts = append(opts, client.Serializable())
	}
	if *limit > 0 {
		opts = append(opts, client.Limit(*limit))
	}
	if *keysOnly {
		opts = append(opts, client.KeysOnly())
	}

	switch {
	case *prefix || *from != "":
		var res *client.RangeResult
		switch {
		case *prefix && len(rest) == 1:
			res, err = e.cl.GetPrefix(ctx, []byte(rest[0]), opts...)
		case *prefix && len(rest) == 0:
			res, err = e.cl.GetPrefix(ctx, nil, opts...)
		case *from != "" && len(rest) == 0:
			res, err = e.cl.GetRange(ctx, []byte(*from), []byte(*to), opts...)
		default:
			return usageErr("-prefix takes at most one KEY; -from takes none")
		}
		if err != nil {
			return err
		}
		return printRange(e, res, *keysOnly, *meta)
	case len(rest) != 1:
		return usageErr("exactly one KEY is required")
	}

	kv, err := e.cl.Get(ctx, []byte(rest[0]), opts...)
	if errors.Is(err, client.ErrNotFound) {
		return &exitError{code: ExitNotFound, msg: "key not found"}
	}
	if err != nil {
		return err
	}
	if e.global.json {
		return writeJSON(e.out, kvJSON(kv))
	}
	if *meta {
		fmt.Fprintf(e.errOut, "mod_revision=%d create_revision=%d\n", kv.ModRevision, kv.CreateRevision)
	}
	_, _ = e.out.Write(kv.Value)
	if !*noNL {
		fmt.Fprintln(e.out)
	}
	return nil
}

func kvJSON(kv *client.KeyValue) map[string]any {
	return map[string]any{
		"key": string(kv.Key), "value": string(kv.Value),
		"mod_revision": kv.ModRevision, "create_revision": kv.CreateRevision,
	}
}

func printRange(e *env, res *client.RangeResult, keysOnly, meta bool) error {
	if e.global.json {
		items := make([]map[string]any, len(res.KVs))
		for i := range res.KVs {
			items[i] = kvJSON(&res.KVs[i])
		}
		return writeJSON(e.out, map[string]any{"kvs": items, "more": res.More, "revision": res.Revision})
	}
	for _, kv := range res.KVs {
		switch {
		case keysOnly:
			fmt.Fprintln(e.out, display(kv.Key))
		case meta:
			fmt.Fprintf(e.out, "%s\t%s\t%d\n", display(kv.Key), display(kv.Value), kv.ModRevision)
		default:
			fmt.Fprintf(e.out, "%s\t%s\n", display(kv.Key), display(kv.Value))
		}
	}
	if res.More {
		fmt.Fprintln(e.errOut, "kvctl: more keys exist beyond -limit")
	}
	return nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	return enc.Encode(v)
}

func cmdPut(ctx context.Context, e *env, args []string) error {
	fs := subFlags("put")
	ttl := fs.Duration("ttl", 0, "make the key expire after this long")
	ifAbsent := fs.Bool("if-absent", false, "write only if the key does not exist")
	ifRev := fs.String("if-revision", "", "write only if the key's mod revision equals this")
	file := fs.String("file", "", "read the value from a file")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) == 0 || len(rest) > 2 {
		return usageErr("KEY and at most one VALUE are required")
	}
	var value []byte
	switch {
	case *file != "":
		if len(rest) != 1 {
			return usageErr("give either VALUE or -file")
		}
		if value, err = os.ReadFile(*file); err != nil {
			return err
		}
	case len(rest) == 2 && rest[1] == "-":
		if value, err = io.ReadAll(e.in); err != nil {
			return err
		}
	case len(rest) == 2:
		value = []byte(rest[1])
	default:
		return usageErr("a VALUE, - for stdin, or -file is required")
	}
	var opts []client.PutOption
	if *ttl > 0 {
		opts = append(opts, client.WithTTL(*ttl))
	}
	if *ifAbsent {
		opts = append(opts, client.IfAbsent())
	}
	if *ifRev != "" {
		n, err := strconv.ParseUint(*ifRev, 10, 64)
		if err != nil {
			return usageErr("-if-revision must be a non-negative integer")
		}
		opts = append(opts, client.IfModRevision(n))
	}
	res, err := e.cl.Put(ctx, []byte(rest[0]), value, opts...)
	if errors.Is(err, client.ErrPreconditionFailed) {
		return &exitError{code: ExitFailure, msg: "precondition failed; nothing was written"}
	}
	if err != nil {
		return err
	}
	if e.global.json {
		return writeJSON(e.out, map[string]any{"revision": res.Revision, "had_previous": res.HadPrev})
	}
	fmt.Fprintf(e.out, "OK revision=%d\n", res.Revision)
	return nil
}

func cmdDel(ctx context.Context, e *env, args []string) error {
	fs := subFlags("del")
	prefix := fs.Bool("prefix", false, "delete every key under the prefix KEY")
	to := fs.String("to", "", "delete the keys from KEY up to (not including) this one")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return usageErr("exactly one KEY is required")
	}
	var n uint64
	switch {
	case *prefix:
		n, err = e.cl.DeletePrefix(ctx, []byte(rest[0]))
	case *to != "":
		n, err = e.cl.DeleteRange(ctx, []byte(rest[0]), []byte(*to))
	default:
		var existed bool
		existed, err = e.cl.Delete(ctx, []byte(rest[0]))
		if existed {
			n = 1
		}
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(e.out, "%d\n", n)
	if n == 0 && !*prefix && *to == "" {
		return &exitError{code: ExitNotFound}
	}
	return nil
}

func cmdCAS(ctx context.Context, e *env, args []string) error {
	fs := subFlags("cas")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 3 {
		return usageErr("KEY, EXPECTED and NEW are required")
	}
	key := []byte(rest[0])
	res, err := e.cl.Txn().If(client.ValueEquals(key, []byte(rest[1]))).Then(client.OpPut(key, []byte(rest[2]))).Commit(ctx)
	if err != nil {
		return err
	}
	if !res.Succeeded {
		fmt.Fprintln(e.out, "FAILED")
		return &exitError{code: ExitFailure}
	}
	fmt.Fprintf(e.out, "OK revision=%d\n", res.Revision)
	return nil
}

func cmdWatch(ctx context.Context, e *env, args []string) error {
	fs := subFlags("watch")
	prefix := fs.Bool("prefix", false, "watch every key under the prefix KEY")
	fromRev := fs.Uint64("from-revision", 0, "replay changes starting at this revision")
	count := fs.Int("count", 0, "stop after this many events (0 = until interrupted)")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 1 {
		return usageErr("at most one KEY")
	}
	opts := client.WatchOptions{FromRevision: *fromRev}
	if len(rest) == 1 {
		if *prefix {
			opts.Prefix = []byte(rest[0])
		} else {
			opts.Key = []byte(rest[0])
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	seen := 0
	for r := range e.cl.Watch(ctx, opts) {
		if r.Err != nil {
			return r.Err
		}
		ev := r.Event
		if e.global.json {
			_ = writeJSON(e.out, map[string]any{"type": ev.Type, "key": string(ev.Key), "value": string(ev.Value), "revision": ev.Revision})
		} else {
			fmt.Fprintf(e.out, "%s\t%s\t%s\t%d\n", ev.Type, display(ev.Key), display(ev.Value), ev.Revision)
		}
		if seen++; *count > 0 && seen >= *count {
			return nil
		}
	}
	return nil
}

func cmdLock(ctx context.Context, e *env, args []string) error {
	fs := subFlags("lock")
	ttl := fs.Duration("ttl", 10*time.Second, "lease length; renewed while the command runs")
	wait := fs.Duration("wait", 0, "give up acquiring the lock after this long (0 = wait forever)")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) < 2 {
		return usageErr("NAME and a COMMAND are required")
	}
	name, argv := rest[0], rest[1:]
	if argv[0] == "--" {
		argv = argv[1:]
	}
	if len(argv) == 0 {
		return usageErr("a COMMAND is required after NAME")
	}
	m := e.cl.NewMutex(name, *ttl)
	lctx := ctx
	if *wait > 0 {
		var cancel context.CancelFunc
		lctx, cancel = context.WithTimeout(ctx, *wait)
		defer cancel()
	}
	if err := m.Lock(lctx); err != nil {
		return fmt.Errorf("acquiring lock %q: %w", name, err)
	}
	fmt.Fprintf(e.errOut, "kvctl: acquired lock %q (fencing token %d)\n", name, m.Revision())

	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = e.in, e.out, e.errOut
	cmd.Env = append(os.Environ(), "KV_LOCK_NAME="+name, "KV_LOCK_TOKEN="+strconv.FormatUint(m.Revision(), 10))
	var runErr error
	var wg sync.WaitGroup
	done := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-m.Lost():
			// The lease could not be renewed: another holder may be running.
			fmt.Fprintf(e.errOut, "kvctl: lost lock %q; stopping the command\n", name)
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
		case <-done:
		}
	}()
	runErr = cmd.Run()
	close(done)
	wg.Wait()
	rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unlockErr := m.Unlock(rctx)

	var ee *exec.ExitError
	switch {
	case errors.As(runErr, &ee):
		return &exitError{code: ee.ExitCode()}
	case runErr != nil:
		return runErr
	case unlockErr != nil:
		return fmt.Errorf("releasing lock: %w", unlockErr)
	}
	return nil
}

func cmdMembers(ctx context.Context, e *env, args []string) error {
	if len(args) == 0 {
		args = []string{"list"}
	}
	switch args[0] {
	case "list":
		members, leader, err := e.cl.Members(ctx)
		if err != nil {
			return err
		}
		return printMembers(e, members, leader)
	case "add":
		if len(args) != 4 {
			return usageErr("members add ID RAFTADDR CLIENTADDR")
		}
		id, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil || id == 0 {
			return usageErr("ID must be a positive integer")
		}
		members, err := e.cl.AddMember(ctx, client.Member{ID: id, RaftAddr: args[2], ClientAddr: args[3]})
		if err != nil {
			return err
		}
		return printMembers(e, members, 0)
	case "remove":
		if len(args) != 2 {
			return usageErr("members remove ID")
		}
		id, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil || id == 0 {
			return usageErr("ID must be a positive integer")
		}
		members, err := e.cl.RemoveMember(ctx, id)
		if err != nil {
			return err
		}
		return printMembers(e, members, 0)
	}
	return usageErr("unknown members subcommand %q", args[0])
}

func printMembers(e *env, members []client.Member, leader uint64) error {
	if e.global.json {
		return writeJSON(e.out, map[string]any{"members": members, "leader": leader})
	}
	for _, m := range members {
		mark := ""
		if m.ID == leader {
			mark = "\tleader"
		}
		fmt.Fprintf(e.out, "%d\traft=%s\tclient=%s%s\n", m.ID, m.RaftAddr, m.ClientAddr, mark)
	}
	return nil
}

func cmdTransfer(ctx context.Context, e *env, args []string) error {
	if len(args) != 1 {
		return usageErr("exactly one node ID is required")
	}
	id, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || id == 0 {
		return usageErr("ID must be a positive integer")
	}
	if err := e.cl.TransferLeader(ctx, id); err != nil {
		return err
	}
	fmt.Fprintf(e.out, "leadership moved to node %d\n", id)
	return nil
}

func cmdStatus(ctx context.Context, e *env, args []string) error {
	fs := subFlags("status")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	failed := 0
	for _, ep := range splitEndpoints(e.global.endpoints) {
		st, err := e.cl.Status(ctx, ep)
		if err != nil {
			fmt.Fprintf(e.out, "%s\tunreachable: %v\n", ep, err)
			failed++
			continue
		}
		if e.global.json {
			_ = writeJSON(e.out, st)
			continue
		}
		fmt.Fprintf(e.out, "%s\tnode=%d\t%s\tterm=%d\tleader=%d\tapplied=%d\tpeers=%v\tversion=%s\n",
			ep, st.NodeID, st.State, st.Term, st.Leader, st.Applied, st.Peers, st.Version)
	}
	if failed > 0 {
		return &exitError{code: ExitFailure}
	}
	return nil
}

func cmdDump(ctx context.Context, e *env, args []string) error {
	fs := subFlags("dump")
	prefix := fs.String("prefix", "", "only keys with this prefix")
	outFile := fs.String("o", "", "write to this file instead of stdout")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return usageErr("dump takes no arguments")
	}
	var w io.Writer = e.out
	if *outFile != "" {
		f, err := os.Create(*outFile)
		if err != nil {
			return err
		}
		defer f.Close()
		w = f
	}
	n, err := e.cl.Dump(ctx, []byte(*prefix), w)
	if err != nil {
		return fmt.Errorf("dump stopped after %d records: %w", n, err)
	}
	fmt.Fprintf(e.errOut, "kvctl: dumped %d keys\n", n)
	return nil
}

func cmdLoad(ctx context.Context, e *env, args []string) error {
	fs := subFlags("load")
	inFile := fs.String("i", "", "read from this file instead of stdin")
	batch := fs.Int("batch", 100, "keys per atomic batch")
	rest, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return usageErr("load takes no arguments")
	}
	var r io.Reader = e.in
	if *inFile != "" {
		f, err := os.Open(*inFile)
		if err != nil {
			return err
		}
		defer f.Close()
		r = f
	}
	n, err := e.cl.Load(ctx, r, *batch)
	if err != nil {
		return fmt.Errorf("load stopped after %d keys: %w", n, err)
	}
	fmt.Fprintf(e.out, "loaded %d keys\n", n)
	return nil
}

func cmdCompact(ctx context.Context, e *env, args []string) error {
	fs := subFlags("compact")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	failed := 0
	for _, ep := range splitEndpoints(e.global.endpoints) {
		res, err := e.cl.Compact(ctx, ep)
		if err != nil {
			fmt.Fprintf(e.out, "%s\tfailed: %v\n", ep, err)
			failed++
			continue
		}
		fmt.Fprintf(e.out, "%s\tcompacted in %dms\tsstable bytes=%d\tfiles per level=%v\n", ep, res.ElapsedMillis, res.LSMBytes, res.LSMFiles)
	}
	if failed > 0 {
		return &exitError{code: ExitFailure}
	}
	return nil
}
