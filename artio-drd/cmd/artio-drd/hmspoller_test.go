package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	krbconfig "github.com/jcmturner/gokrb5/v8/config"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsthrift"
)

// A Kerberos replayer that cannot be built must stop startup with its error.
// Before the fix the error was assigned to a shadowed variable, so the daemon
// started with a nil replayer and panicked on the first metadata event.
func TestBuildHMSPollerFailsWhenKerberosReplayerCannotBeBuilt(t *testing.T) {
	original := newKerberosReplayer
	t.Cleanup(func() { newKerberosReplayer = original })
	newKerberosReplayer = func(string, time.Duration, *krbclient.Client, string) (*hmsthrift.Replayer, error) {
		return nil, errors.New("replayer construction failed")
	}

	dr := daemonconfig.DRConfig{
		Primary: daemonconfig.PrimaryConfig{HMS: "primary-hms:9083", HMSSPN: "hive/primary-hms@EXAMPLE.TEST"},
		Sinks: []daemonconfig.SinkConfig{{
			Name:     "dr",
			Metadata: daemonconfig.MetadataSinkConfig{Kind: "HMS", HMS: "dr-hms:9083", LocationMode: "RELATIVE", StripAuthorities: []string{"primary-nn:8020"}},
		}},
	}
	kerberos := krbclient.NewWithPassword("artio", "EXAMPLE.TEST", "unused", krbconfig.New())

	_, replayer, err := buildHMSPoller(dr, nil, kerberos, nil, nil)
	if err == nil {
		t.Fatal("buildHMSPoller succeeded although the Kerberos replayer could not be built")
	}
	if !strings.Contains(err.Error(), "replayer construction failed") {
		t.Fatalf("error does not carry the replayer failure: %v", err)
	}
	if replayer != nil {
		t.Fatalf("a replayer was returned alongside the error: %#v", replayer)
	}
}
