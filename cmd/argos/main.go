package main

import (
	"context"
	"os"

	"github.com/argos-io/argos/cmd/argos/internal/cli"
)

func main() {
	code := cli.Run(context.Background(), os.Args[1:], os.Stdout, os.Stderr, cli.Options{})
	os.Exit(code)
}
