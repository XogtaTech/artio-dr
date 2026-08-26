package replication

import "testing"

func TestPathFilterMatchesJavaConformanceCases(t *testing.T) {
	tests := []struct {
		name     string
		includes []string
		excludes []string
		path     string
		want     bool
	}{
		{name: "allow all", path: "/anything", want: true},
		{name: "single star", includes: []string{"/warehouse/*"}, path: "/warehouse/orders", want: true},
		{name: "single star no slash", includes: []string{"/warehouse/*"}, path: "/warehouse/orders/data.parq"},
		{name: "double star", includes: []string{"/warehouse/**"}, path: "/warehouse/orders/dt=2026/a.parq", want: true},
		// A trailing "/**" must scope the prefix itself too: the database node
		// /sales and a MKDIR of /warehouse are part of the included tree.
		{name: "double star covers the root", includes: []string{"/warehouse/**"}, path: "/warehouse", want: true},
		{name: "double star covers sibling-adjacent prefix", includes: []string{"/sales/**"}, path: "/sales", want: true},
		{name: "double star does not leak outside", includes: []string{"/sales/**"}, path: "/salesforce", want: false},
		{name: "exclude wins", includes: []string{"/warehouse/**"}, excludes: []string{"/warehouse/**/_temporary/**"}, path: "/warehouse/sales.db/orders/_temporary/0/a.parq"},
		{name: "question mark", includes: []string{"/warehouse/orders_?"}, path: "/warehouse/orders_a", want: true},
		{name: "question mark required", includes: []string{"/warehouse/orders_?"}, path: "/warehouse/orders_"},
		{name: "literal dot", includes: []string{"/warehouse/sales.db/**"}, path: "/warehouse/salesXdb/orders"},
		{name: "exclude only allows other", excludes: []string{"/tmp/**"}, path: "/warehouse/orders", want: true},
		{name: "hive staging", includes: []string{"/warehouse/**"}, excludes: []string{"/warehouse/**/.hive-staging_*/**"}, path: "/warehouse/sales.db/orders/.hive-staging_hive_123/-ext-10000/a.parq"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			filter, err := NewPathFilter(test.includes, test.excludes)
			if err != nil {
				t.Fatal(err)
			}
			if got := filter.ShouldReplicate(test.path); got != test.want {
				t.Fatalf("ShouldReplicate(%q) = %t, want %t", test.path, got, test.want)
			}
		})
	}
}

// Paths reach the daemon both cluster-local and fully qualified — inotify
// reports one form, the metastore stores the other. An authority says where a
// file is, not whether it is in scope, so a glob written in cluster-local
// terms must cover both.
func TestFilterIgnoresSchemeAndAuthority(t *testing.T) {
	filter, err := NewPathFilter([]string{"/warehouse/**"}, []string{"/warehouse/**/_tmp/**"})
	if err != nil {
		t.Fatal(err)
	}
	for _, included := range []string{
		"/warehouse/sales.db/x.parq",
		"hdfs://primary-nn:8020/warehouse/sales.db/x.parq",
		"hdfs://nameservice1/warehouse/sales.db/x.parq",
		"webhdfs://gateway:14000/warehouse/sales.db/x.parq",
	} {
		if !filter.ShouldReplicate(included) {
			t.Errorf("%s should be in scope", included)
		}
	}
	// Exclusions have to survive the same normalisation.
	for _, excluded := range []string{
		"/warehouse/sales.db/_tmp/x.parq",
		"hdfs://nameservice1/warehouse/sales.db/_tmp/x.parq",
	} {
		if filter.ShouldReplicate(excluded) {
			t.Errorf("%s should be excluded", excluded)
		}
	}
}
