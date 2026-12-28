// Command kvd runs one node of the replicated key-value store.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/VegetableDev0701/hello-go/internal/config"
	"github.com/VegetableDev0701/hello-go/internal/daemon"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	// The config file is read first so flags can override it.
	var configPath string
	var showVersion bool
	pre := flag.NewFlagSet("kvd", flag.ContinueOnError)
	pre.SetOutput(os.Stderr)
	pre.StringVar(&configPath, "config", "", "JSON configuration file (flags override it)")
	pre.BoolVar(&showVersion, "version", false, "print the version and exit")

	cfg := config.Default()
	var err error
	if path := findConfigArg(args); path != "" {
		if cfg, err = config.Load(path); err != nil {
			fmt.Fprintf(os.Stderr, "kvd: %v\n", err)
			return 2
		}
	}
	peers, tokens := cfg.BindFlags(pre)
	if err := pre.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if showVersion {
		fmt.Println("kvd", daemon.Version)
		return 0
	}
	if err := cfg.ApplyOverrides(*peers, *tokens); err != nil {
		fmt.Fprintf(os.Stderr, "kvd: %v\n", err)
		return 2
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "kvd: invalid configuration:\n%v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := daemon.Run(ctx, cfg, nil); err != nil {
		fmt.Fprintf(os.Stderr, "kvd: %v\n", err)
		return 1
	}
	return 0
}

// findConfigArg extracts the value of -config / --config from args.
func findConfigArg(args []string) string {
	for i, a := range args {
		switch {
		case a == "-config" || a == "--config":
			if i+1 < len(args) {
				return args[i+1]
			}
		case len(a) > 8 && (a[:8] == "-config=" || a[:9] == "--config="):
			if a[1] == '-' {
				return a[9:]
			}
			return a[8:]
		}
	}
	return ""
}
