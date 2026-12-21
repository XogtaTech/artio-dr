package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	krbconfig "github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hdfsclient"
	hmsstream "github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
	hmsthrift "github.com/xogtatech/artio-dr/artio-drd/internal/hmsthrift"
	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

const payload = "artio-dr secure hdfs acceptance payload\n"

type result struct {
	HistoricalFirstTxID int64  `json:"historical_first_txid"`
	HistoricalLastTxID  int64  `json:"historical_last_txid"`
	ResumedLastTxID     int64  `json:"resumed_last_txid"`
	EncryptedPath       string `json:"encrypted_path"`
	Payload             string `json:"payload"`
	HMSEventID          int64  `json:"hms_event_id"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "secure Hadoop acceptance failed:", err)
		os.Exit(1)
	}
}

func run() error {
	namenode := flag.String("namenode", "", "NameNode RPC host:port")
	kmsURL := flag.String("kms-url", "", "MiniKMS service root URL")
	krb5Conf := flag.String("krb5-conf", "", "krb5.conf path")
	keytabPath := flag.String("keytab", "", "client keytab path")
	realm := flag.String("realm", "", "Kerberos realm")
	principal := flag.String("principal", "hdfs/localhost", "client principal without realm")
	namenodeSPN := flag.String("namenode-spn", "hdfs/localhost", "NameNode service principal without realm")
	kmsSPN := flag.String("kms-spn", "HTTP/localhost", "KMS HTTP service principal without realm")
	encryptedPath := flag.String("encrypted-path", "/ez/go-payload", "encrypted HDFS destination")
	sourceEZPath := flag.String("source-ez-path", "/ez-primary/source-payload",
		"file in an encryption zone keyed differently from the target")
	sourceEZKey := flag.String("source-ez-key", "primary-key", "the source zone's KMS key")
	targetEZKey := flag.String("target-ez-key", "dr-key", "the target zone's KMS key")
	keyDisjointTarget := flag.String("key-disjoint-target", "/ez/from-primary-zone",
		"where the cross-key copy lands")
	hmsAddr := flag.String("hms", "", "kerberized HMS Thrift host:port")
	hmsSPN := flag.String("hms-spn", "hive/localhost", "HMS service principal without realm")
	qop := flag.String("qop", "authentication", "hadoop.rpc.protection level of the cluster")
	// Separate from -qop because Hadoop treats them separately. Driving both
	// from one flag makes a client/server mismatch on one of them impossible to
	// express, and so impossible to rule out.
	delegationToken := flag.String("delegation-token", "",
		"Hadoop delegation token to exercise the DIGEST-MD5 path with")
	dataQop := flag.String("data-qop", "", "dfs.data.transfer.protection level (defaults to -qop)")
	// MiniKMS serves plain http on localhost; the KMS client refuses that
	// unless told it is a development loopback.
	allowLoopbackHTTP := flag.Bool(linkpolicy.Flag, false, "accept a plain-http KMS on a loopback address (MiniKMS)")
	flag.Parse()
	if *allowLoopbackHTTP {
		linkpolicy.Allow()
	}
	if *dataQop == "" {
		*dataQop = *qop
	}

	for name, value := range map[string]string{
		"namenode": *namenode, "kms-url": *kmsURL, "krb5-conf": *krb5Conf,
		"keytab": *keytabPath, "realm": *realm,
	} {
		if value == "" {
			return fmt.Errorf("--%s is required", name)
		}
	}

	configuration, err := krbconfig.Load(*krb5Conf)
	if err != nil {
		return fmt.Errorf("load krb5 configuration: %w", err)
	}
	credentials, err := keytab.Load(*keytabPath)
	if err != nil {
		return fmt.Errorf("load keytab: %w", err)
	}
	kerberosClient := krbclient.NewWithKeytab(
		*principal,
		*realm,
		credentials,
		configuration,
		krbclient.DisablePAFXFAST(true),
	)
	if err := kerberosClient.Login(); err != nil {
		return fmt.Errorf("kerberos login: %w", err)
	}
	defer kerberosClient.Destroy()

	httpClient := &http.Client{Timeout: 20 * time.Second}
	kmsClient, err := hdfsclient.NewSPNEGOKMSClient(*kmsURL, kerberosClient, httpClient, *kmsSPN)
	if err != nil {
		return err
	}
	clientOptions := hdfs.ClientOptions{
		Addresses:                    []string{*namenode},
		KerberosClient:               kerberosClient,
		KerberosServicePrincipleName: *namenodeSPN,
		DataTransferProtection:       *dataQop,
		UseDatanodeHostname:          true,
		EDEKDecryptor:                kmsClient,
		RequireEncryption:            true,
	}
	hdfsClient, err := hdfsclient.New(clientOptions)
	if err != nil {
		return fmt.Errorf("connect to Kerberized NameNode: %w", err)
	}
	defer hdfsClient.Close()

	historical, err := hdfsClient.GetEditsFromTxID(1)
	if err != nil {
		return fmt.Errorf("read retained edits from txid 1: %w", err)
	}
	if historical.FirstTxID != 1 || historical.LastTxID < historical.FirstTxID || len(historical.Batches) == 0 {
		return fmt.Errorf("invalid historical edit response: first=%d last=%d batches=%d",
			historical.FirstTxID, historical.LastTxID, len(historical.Batches))
	}

	writer, err := hdfsClient.Create(*encryptedPath)
	if err != nil {
		return fmt.Errorf("create encrypted HDFS file: %w", err)
	}
	if _, err := writer.Write([]byte(payload)); err != nil {
		return fmt.Errorf("write encrypted HDFS file: %w", err)
	}
	if err := closeWriter(writer); err != nil {
		return fmt.Errorf("close encrypted HDFS file: %w", err)
	}
	if err := verifyKeyDisjointCopy(clientOptions, kerberosClient,
		*sourceEZPath, *keyDisjointTarget, *targetEZKey, *sourceEZKey); err != nil {
		return fmt.Errorf("key-disjoint copy: %w", err)
	}

	reader, err := hdfsClient.Open(*encryptedPath)
	if err != nil {
		return fmt.Errorf("open encrypted HDFS file: %w", err)
	}
	decrypted, err := io.ReadAll(reader)
	closeErr := reader.Close()
	if err != nil {
		return fmt.Errorf("read encrypted HDFS file: %w", err)
	}
	if closeErr != nil {
		return fmt.Errorf("close encrypted HDFS reader: %w", closeErr)
	}
	if string(decrypted) != payload {
		return fmt.Errorf("the Go client's encrypted read returned %q, want %q", decrypted, payload)
	}

	lastReadTxID := historical.LastTxID
	var resumed hdfsclient.Edits
	for attempt := 0; attempt < 50; attempt++ {
		resumed, err = hdfsclient.FetchAfter(hdfsClient, lastReadTxID)
		if err != nil {
			return fmt.Errorf("resume edits after txid %d: %w", lastReadTxID, err)
		}
		if resumed.LastTxID != -1 {
			lastReadTxID = resumed.LastTxID
		}
		if len(resumed.Batches) != 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(resumed.Batches) == 0 {
		return errors.New("no live inotify event observed after encrypted write")
	}

	hmsEventID := int64(-1)
	if *hmsAddr != "" {
		hmsEventID, err = verifyHMS(*hmsAddr, *hmsSPN, kerberosClient)
		if err != nil {
			return fmt.Errorf("kerberized HMS: %w", err)
		}
	}

	// The delegation-token path is a different mechanism on the same endpoint,
	// so it is checked against the same live metastore rather than a fake.
	if *hmsAddr != "" && *delegationToken != "" {
		if err := verifyDelegationToken(*hmsAddr, *delegationToken, *hmsSPN); err != nil {
			return fmt.Errorf("delegation token: %w", err)
		}
	}

	return json.NewEncoder(os.Stdout).Encode(result{
		HistoricalFirstTxID: historical.FirstTxID,
		HistoricalLastTxID:  historical.LastTxID,
		ResumedLastTxID:     lastReadTxID,
		EncryptedPath:       *encryptedPath,
		Payload:             payload,
		HMSEventID:          hmsEventID,
	})
}

// verifyHMS proves the SASL/GSSAPI Thrift transport against the real KDC:
// negotiate with the metastore, read its current notification id, then poll
// the notification log for the CREATE_DATABASE event the fixture wrote over
// the same authenticated transport.
func verifyHMS(addr, spn string, kerberosClient *krbclient.Client) (int64, error) {
	var current int64
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(3 * time.Second)
		}
		err := hmsAttempt(addr, spn, kerberosClient, &current)
		if err == nil {
			return current, nil
		}
		lastErr = err
		fmt.Printf("[hms] attempt %d failed: %v\n", attempt+1, err)
	}
	return 0, lastErr
}

func hmsAttempt(addr, spn string, kerberosClient *krbclient.Client, current *int64) error {
	client, err := hmsthrift.NewKerberosClient(addr, 30*time.Second, kerberosClient, spn)
	if err != nil {
		return err
	}
	defer client.Close()

	id, err := client.CurrentNotificationEventID(context.Background())
	if err != nil {
		return fmt.Errorf("SASL get_current_notificationEventId: %w", err)
	}
	fmt.Printf("SASL negotiation succeeded; metastore holds notification id %d\n", id)
	*current = id

	deadline := time.Now().Add(60 * time.Second)
	after := int64(0)
	for time.Now().Before(deadline) {
		notifications, err := client.GetNextNotifications(context.Background(), after, 1000)
		if err != nil {
			return fmt.Errorf("SASL get_next_notification: %w", err)
		}
		for _, n := range notifications {
			if strings.EqualFold(n.EventType, "CREATE_DATABASE") &&
				strings.EqualFold(n.Database, "sales") {
				event := hmsstream.Normalize(n)
				if event.Type != hmsstream.EventCreateDatabase {
					return fmt.Errorf("normalized CREATE_DATABASE to %q", event.Type)
				}
				fmt.Printf("observed HMS notification: id=%d type=%s db=%s\n",
					n.EventID, n.EventType, n.Database)
				*current = n.EventID

				// Keep polling the SAME connection. Finding the event on the
				// first poll would otherwise leave this at two RPCs, and the
				// faults this fixture exists to catch all appear later: a
				// reply parsed one byte short desynchronises the NEXT call,
				// and under auth-int/auth-conf every frame carries an
				// incrementing sequence number, so a sequence fault first
				// shows on the second wrapped frame.
				const extraPolls = 12
				for i := 0; i < extraPolls; i++ {
					if _, err := client.GetNextNotifications(
						context.Background(), n.EventID, 1000); err != nil {
						return fmt.Errorf("SASL poll %d of %d on the same connection: %w",
							i+1, extraPolls, err)
					}
				}
				fmt.Printf("SASL session survived %d further RPCs on one connection\n",
					extraPolls)
				return nil
			}
			if n.EventID > after {
				after = n.EventID
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return errors.New("no CREATE_DATABASE notification observed within 60s")
}

func closeWriter(writer *hdfs.FileWriter) error {
	for attempt := 0; attempt < 20; attempt++ {
		err := writer.Close()
		if err == nil {
			return nil
		}
		if !hdfs.IsErrReplicating(err) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("HDFS replication did not complete")
}
