package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"gopkg.in/yaml.v3"

	"github.com/xogtatech/artio-dr/artio-drd/internal/icebergrepl"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
)

// runIceberg replicates an Iceberg lake from one cloud's catalog and store
// to another's, from the tables' snapshot logs.
//
//	artio-drd iceberg <config.yaml> [--once] [-allow-env-secrets]
//
// The config's string values may name variables (${AWS_...}), so a
// credential need not be written into the file. A credential comes from
// NAME_FILE — an owner-only file, as a Kubernetes or Docker secret mounts it —
// and from the plain variable NAME only under -allow-env-secrets (or
// ARTIO_ALLOW_ENV_SECRETS=1). See internal/secretenv.
//
// The config is either one pair — a source and a target — or the whole
// estate: every cloud under `clouds`, and `self` naming the one this process
// runs in. In the estate form the same file and the same image are deployed
// to every cloud, each works out that it is the source and that the others
// are its targets, and one process replicates to all of them at once, each
// pair keeping its own state file.
func runIceberg(args []string) int {
	args, err := secretenv.Flags(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "artio-drd:", err)
		return 2
	}
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: artio-drd iceberg <config.yaml> [--once] [-allow-env-secrets]")
		return 2
	}
	raw, err := os.ReadFile(args[0]) // #nosec G703 -- the operator's config path from the command line
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	// ${NAME} expands as it always has, except that NAME_FILE is honoured
	// for every NAME, and a NAME that holds a credential (a secret, password,
	// token or key) is refused from the plain environment unless the operator
	// opted in with -allow-env-secrets.
	expanded, err := secretenv.Expand(string(raw))
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		return 2
	}
	// Decoded strictly into whichever form the file is — the estate form
	// when it has `clouds`, the pair form otherwise — so a misspelt key is
	// refused, named, rather than dropped.
	var probe map[string]any
	if err := yaml.Unmarshal([]byte(expanded), &probe); err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		return 2
	}
	_, estateForm := probe["clouds"]
	var estate icebergrepl.EstateConfig
	if estateForm {
		if err := decodeStrict(expanded, &estate); err != nil {
			fmt.Fprintln(os.Stderr, "config:", err)
			return 2
		}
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
	if err := decodeStrict(expanded, &cfg); err != nil {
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

// decodeStrict decodes one YAML document, refusing keys the target does not
// know and a second document.
func decodeStrict(text string, into any) error {
	decoder := yaml.NewDecoder(strings.NewReader(text))
	decoder.KnownFields(true)
	if err := decoder.Decode(into); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("the file is empty")
		}
		return fmt.Errorf("%w (unknown keys are refused, not ignored)", err)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("the file holds more than one YAML document")
	}
	return nil
}
