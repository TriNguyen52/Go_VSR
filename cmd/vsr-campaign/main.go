// Command vsr-campaign records bounded fault campaigns and verifies exact replays.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/TriNguyen52/Go_VSR/internal/cli"
)

func main() {
	if err := cli.Run(os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
