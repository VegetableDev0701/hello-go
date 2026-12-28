// Command kvctl is the command-line client for a kvd cluster.
package main

import (
	"os"

	"github.com/VegetableDev0701/hello-go/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
