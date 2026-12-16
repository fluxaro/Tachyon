// Command tachyon is the Tachyon LLM/API gateway CLI and server.
package main

import (
	"fmt"
	"os"
)

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "serve":
		if err := runServe(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "tachyon serve: %v\n", err)
			os.Exit(1)
		}
	case "version":
		fmt.Printf("tachyon %s\n", version)
	case "migrate":
		if err := runMigrate(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "tachyon migrate: %v\n", err)
			os.Exit(1)
		}
	case "keygen":
		if err := runKeygen(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "tachyon keygen: %v\n", err)
			os.Exit(1)
		}
	case "bench":
		if err := runBench(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "tachyon bench: %v\n", err)
			os.Exit(1)
		}
	case "healthcheck":
		if err := runHealthcheck(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "tachyon healthcheck: %v\n", err)
			os.Exit(1)
		}
	default:
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "Usage: tachyon <command> [flags]")
	fmt.Fprintln(os.Stderr, "Commands: serve, version, keygen, migrate, bench, healthcheck")
}
