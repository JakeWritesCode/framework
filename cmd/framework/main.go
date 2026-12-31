// Command framework generates and extends projects using the tested starter.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/JakeWritesCode/framework/internal/scaffold"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usageError()
	}
	switch args[0] {
	case "init":
		flags := flag.NewFlagSet("init", flag.ContinueOnError)
		flags.SetOutput(stderr)
		var with string
		flags.StringVar(&with, "with", "", "bundled app to include (users)")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 {
			return usageError()
		}
		if with != "users" {
			return errors.New("init: --with users is required")
		}
		if err := scaffold.Init(ctx, "."); err != nil {
			return err
		}
		_, err := fmt.Fprintln(stdout, "initialized users starter")
		return err
	case "add":
		if len(args) != 2 || args[1] != "users" {
			return errors.New("usage: framework add users")
		}
		result, err := scaffold.AddUsers(ctx, ".")
		if err != nil {
			return err
		}
		_, err = fmt.Fprint(stdout, result.Wiring)
		return err
	case "startapp":
		if len(args) != 2 {
			return errors.New("usage: framework startapp <name>")
		}
		result, err := scaffold.StartApp(ctx, ".", args[1])
		if err != nil {
			return err
		}
		_, err = fmt.Fprint(stdout, result.Wiring)
		return err
	case "help", "-h", "--help":
		_, err := fmt.Fprintln(stdout, "usage: framework init --with users | framework add users | framework startapp <name>")
		return err
	default:
		return fmt.Errorf("unknown command %q; %w", args[0], usageError())
	}
}

func usageError() error {
	return errors.New("usage: framework init --with users | framework add users | framework startapp <name>")
}
