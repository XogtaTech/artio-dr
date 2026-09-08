package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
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
//
// The config is either one pair — a source and a target — or the whole
// estate: every cloud under `clouds`, and `self` naming the one this process
// runs in. In the estate form the same file and the same image are deployed
// to every cloud, each works out that it is the source and that the others
// are its targets, and one process replicates to all of them at once, each
// pair keeping its own state file.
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
	expanded := os.ExpandEnv(string(raw))
	var estate icebergrepl.EstateConfig
	if err := yaml.Unmarshal([]byte(expanded), &estate); err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		return 2
	}
	once := false
	for _, a := range args[1:] {
		if a == "--once" {
			once = true
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(estate.Clouds) > 0 {
		return runEstate(ctx, estate, once)
	}
	var cfg icebergrepl.Config
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		return 2
	}
	r, err := icebergrepl.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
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

// runEstate replicates from this cloud to every other cloud in the config,
// one replicator per target, all in this process. A target that fails does
// not stop the others: a cloud being unreachable is exactly the condition
// the replicas exist for, and the rest of the estate should keep converging.
func runEstate(ctx context.Context, estate icebergrepl.EstateConfig, once bool) int {
	names, cfgs, err := estate.Pairs()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Fprintf(os.Stderr, "artio-drd: %s replicating to %v\n", estate.Self, names)
	var wg sync.WaitGroup
	failed := make([]bool, len(cfgs))
	for i := range cfgs {
		r, err := icebergrepl.New(cfgs[i])
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s -> %s: %v\n", estate.Self, names[i], err)
			return 2
		}
		r.Log = log.New(os.Stderr, estate.Self+" -> "+names[i]+": ", log.LstdFlags)
		wg.Add(1)
		go func(i int, r *icebergrepl.Replicator) {
			defer wg.Done()
			if once {
				outcomes, err := r.Once(ctx)
				if err != nil {
					fmt.Fprintf(os.Stderr, "%s -> %s: %v\n", estate.Self, names[i], err)
					failed[i] = true
					return
				}
				for _, o := range outcomes {
					if o.Err != nil {
						failed[i] = true
					}
				}
				return
			}
			if err := r.Run(ctx); err != nil {
				fmt.Fprintf(os.Stderr, "%s -> %s: %v\n", estate.Self, names[i], err)
				failed[i] = true
			}
		}(i, r)
	}
	wg.Wait()
	for _, f := range failed {
		if f {
			return 1
		}
	}
	return 0
}
