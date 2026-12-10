// Command adc records agentic development events in a local outbox and
// ships them to files, HTTP endpoints or brokers.
package main

import (
	"os"

	"github.com/ako/mxadec/internal/cli"
)

func main() {
	os.Exit(cli.Run(cli.Env{Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr}, os.Args[1:]))
}
