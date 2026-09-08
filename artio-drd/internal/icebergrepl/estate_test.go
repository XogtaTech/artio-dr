package icebergrepl

import "testing"

func estate() EstateConfig {
	e := EstateConfig{Self: "gcp", Namespaces: []string{"silver", "gold"}, StateDir: "/state", PollIntervalMS: 30000}
	e.Clouds = map[string]CloudSide{
		"aws":   {Catalog: CatalogConfig{Kind: "glue"}, Store: StoreConfig{Kind: "s3", Bucket: "a"}},
		"gcp":   {Catalog: CatalogConfig{Kind: "rest"}, Store: StoreConfig{Kind: "gcs", Bucket: "g"}},
		"azure": {Catalog: CatalogConfig{Kind: "rest"}, Store: StoreConfig{Kind: "catalog"}},
	}
	return e
}

// The whole point: one file, deployed everywhere, and the process works out
// that it is the source and that the others are targets.
func TestSelfIsTheSourceAndEveryOtherCloudIsATarget(t *testing.T) {
	names, cfgs, err := estate().Pairs()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfgs) != 2 || names[0] != "aws" || names[1] != "azure" {
		t.Fatalf("targets %v", names)
	}
	for i, c := range cfgs {
		if c.Source.Store.Kind != "gcs" {
			t.Fatalf("%s: source is %q, want the self cloud", names[i], c.Source.Store.Kind)
		}
		if c.Source.Namespaces[0] != "silver" || c.PollIntervalMS != 30000 {
			t.Fatalf("%s: estate-wide settings not carried: %+v", names[i], c)
		}
	}
	if cfgs[0].Target.Catalog.Kind != "glue" || cfgs[1].Target.Store.Kind != "catalog" {
		t.Fatal("targets did not take their own cloud's blocks")
	}
}

// Each pair remembers its own position, or adding a third cloud would make
// the second re-read everything the first had already carried.
func TestEachPairKeepsItsOwnState(t *testing.T) {
	_, cfgs, err := estate().Pairs()
	if err != nil {
		t.Fatal(err)
	}
	if cfgs[0].StateFile == cfgs[1].StateFile {
		t.Fatalf("both pairs share %q", cfgs[0].StateFile)
	}
	if cfgs[0].StateFile != "/state/artio-gcp-to-aws.json" {
		t.Fatalf("state file is %q", cfgs[0].StateFile)
	}
}

func TestSelfMustNameAKnownCloud(t *testing.T) {
	e := estate()
	e.Self = "oracle"
	if _, _, err := e.Pairs(); err == nil {
		t.Fatal("an unknown self must be refused, not silently replicate nowhere")
	}
	e.Self = ""
	if _, _, err := e.Pairs(); err == nil {
		t.Fatal("a missing self must be refused")
	}
}
