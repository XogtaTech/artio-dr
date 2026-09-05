package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"gopkg.in/yaml.v3"

	"github.com/xogtatech/artio-dr/artio-drd/internal/icebergrepl"
)

// runIceberg replicates an Iceberg lake from one cloud's catalog and store
// to another's, from the tables' snapshot logs.
//
//	artio-drd iceberg <config.yaml> [--once]
//
// The config's string values may name environment variables (${AWS_...}),
// so a credential can come from the shell that started the daemon rather
// than from the file.
func runIceberg(args []string) int {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: artio-drd iceberg <config.yaml> [--once]")
		return 2
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	var cfg icebergrepl.Config
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(raw))), &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		return 2
	}
	once := false
	for _, a := range args[1:] {
		if a == "--once" {
			once = true
		}
	}
	r, err := icebergrepl.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if once {
		outcomes, err := r.Once(ctx)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		failed := 0
		for _, o := range outcomes {
			if o.Err != nil {
				failed++
			}
		}
		if failed > 0 {
			return 1
		}
		return 0
	}
	if err := r.Run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
