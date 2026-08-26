package daemonruntime

import "testing"

func TestParseNameNodeSeparatesRPCAddressAndSPNHost(t *testing.T) {
	address, host, err := parseNameNode("hdfs://nn.example.com:8020")
	if err != nil {
		t.Fatal(err)
	}
	if address != "nn.example.com:8020" || host != "nn.example.com" {
		t.Fatalf("address=%q host=%q", address, host)
	}
}

func TestParseNameNodeRejectsPath(t *testing.T) {
	if _, _, err := parseNameNode("hdfs://nn.example.com:8020/warehouse"); err == nil {
		t.Fatal("expected NameNode path to be rejected")
	}
}
