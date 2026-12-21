package hmsstream

import "testing"

// A cluster answers to more than one prefix: an HA nameservice and a
// host:port name the same NameNode, and the metastore stores whichever the
// writing client used. Rewriting only the canonical spelling leaves the rest
// pointing at the primary after they land on DR — the failure is silent, and
// it points DR queries back across the link.
func TestRewriteCoversEverySourceAlias(t *testing.T) {
	rewrite, err := NewLocationRewrite("PREFIX",
		"hdfs://primary-nn:8020", "hdfs://dr-nn:8020", nil,
		"hdfs://nameservice1", "hdfs://primary-nn.example.com:8020")
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{
		"hdfs://primary-nn:8020/warehouse/sales.db",
		"hdfs://nameservice1/warehouse/sales.db",
		"hdfs://primary-nn.example.com:8020/warehouse/sales.db",
	} {
		if got, err := rewrite.RewriteLocation(source); err != nil || got != "hdfs://dr-nn:8020/warehouse/sales.db" {
			t.Errorf("RewriteLocation(%s) = %s, %v", source, got, err)
		}
	}
	// A genuinely foreign cluster is left alone: it is not this primary.
	other := "hdfs://other-cluster:8020/warehouse/sales.db"
	if got, _ := rewrite.RewriteLocation(other); got != other {
		t.Errorf("a foreign cluster was rewritten: %s -> %s", other, got)
	}
}

// Bodies carry locations too, and must be rewritten the same way.
func TestRewriteBodyCoversEverySourceAlias(t *testing.T) {
	rewrite, _ := NewLocationRewrite("PREFIX",
		"hdfs://primary-nn:8020", "hdfs://dr-nn:8020", nil, "hdfs://nameservice1")
	body := `{"a":"hdfs://primary-nn:8020/w/x","b":"hdfs://nameservice1/w/y"}`
	want := `{"a":"hdfs://dr-nn:8020/w/x","b":"hdfs://dr-nn:8020/w/y"}`
	if got, err := rewrite.RewriteBody(body); err != nil || got != want {
		t.Fatalf("RewriteBody = %s, %v, want %s", got, err, want)
	}
}
