package icebergrepl

import (
	"fmt"
	"path/filepath"
	"sort"
)

// EstateConfig is one file that describes every cloud in the estate, so every
// cluster runs the same image with the same configuration and works out its
// own place in it. Self names the cloud this process is running in — from the
// pod's environment, so the config itself is identical everywhere — and every
// other cloud in Clouds becomes a target.
//
// The alternative was a config per ordered pair, which is six files for three
// clouds and a deployment that has to be told which one it is. This is one
// file and a single environment variable that the agent image already sets.
type EstateConfig struct {
	// Self is the key in Clouds for the cloud this process runs in. Empty
	// means the file is a plain single-pair Config, not an estate.
	Self string `yaml:"self"`
	// Clouds is every cloud that holds a copy, keyed by a short name.
	Clouds map[string]CloudSide `yaml:"clouds"`
	// Namespaces and Tables select what crosses, for every pair alike.
	Namespaces []string `yaml:"namespaces"`
	Tables     []string `yaml:"tables"`
	// StateDir holds one state file per target, so each pair remembers its
	// own position and a new target does not re-read the ones already done.
	StateDir       string `yaml:"stateDir"`
	PollIntervalMS int    `yaml:"pollIntervalMs"`
	CopyWorkers    int    `yaml:"copyWorkers"`
}

// CloudSide is one cloud's catalog and store. It is written once and read
// from both ends: as the source when this is the cloud we run in, as the
// target when it is not. Credentials are therefore explicit rather than
// implied by a pod identity — the same block has to work from outside.
type CloudSide struct {
	Catalog CatalogConfig `yaml:"catalog"`
	Store   StoreConfig   `yaml:"store"`
	// NamespaceSuffix and NamespaceMap apply when this cloud is the target.
	NamespaceSuffix string            `yaml:"namespaceSuffix"`
	NamespaceMap    map[string]string `yaml:"namespaceMap"`
}

// Pairs expands the estate into one Config per target: source is Self, and
// every other cloud is a target, in a stable order so logs and state files
// are predictable. The names are returned beside the configs because a caller
// wants to say which pair a message belongs to.
func (e EstateConfig) Pairs() ([]string, []Config, error) {
	if e.Self == "" {
		return nil, nil, fmt.Errorf("estate config: self is required (the cloud this process runs in)")
	}
	src, ok := e.Clouds[e.Self]
	if !ok {
		return nil, nil, fmt.Errorf("estate config: self is %q, which is not one of the clouds %v", e.Self, e.names())
	}
	if len(e.Clouds) < 2 {
		return nil, nil, fmt.Errorf("estate config: %q is the only cloud; there is nowhere to replicate to", e.Self)
	}
	dir := e.StateDir
	if dir == "" {
		dir = "/state"
	}
	var names []string
	var cfgs []Config
	for _, name := range e.names() {
		if name == e.Self {
			continue
		}
		dst := e.Clouds[name]
		var c Config
		c.Source.Catalog, c.Source.Store = src.Catalog, src.Store
		c.Source.Namespaces, c.Source.Tables = e.Namespaces, e.Tables
		c.Target.Catalog, c.Target.Store = dst.Catalog, dst.Store
		c.Target.NamespaceSuffix, c.Target.NamespaceMap = dst.NamespaceSuffix, dst.NamespaceMap
		c.StateFile = filepath.Join(dir, "artio-"+e.Self+"-to-"+name+".json")
		c.PollIntervalMS, c.CopyWorkers = e.PollIntervalMS, e.CopyWorkers
		names = append(names, name)
		cfgs = append(cfgs, c)
	}
	return names, cfgs, nil
}

func (e EstateConfig) names() []string {
	out := make([]string, 0, len(e.Clouds))
	for k := range e.Clouds {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
