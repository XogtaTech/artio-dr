package main

import (
	"bytes"
	"fmt"
	"io"
	"strings"

	krb "github.com/jcmturner/gokrb5/v8/client"
	"github.com/xogtatech/artio-dr/third_party/hdfs"

	"github.com/xogtatech/artio-dr/artio-drd/internal/hdfsclient"
)

// verifyKeyDisjointCopy copies a file from a zone under one key into a zone
// under another, which is the shape a DR site takes when its KMS holds keys
// the primary cannot use.
//
// The read decrypts an EDEK issued under the source zone's key; the write
// takes an EDEK the NameNode issues under the target zone's key. Nothing in
// the copy path carries a key across, and ExpectedEncryptionKey asserts the
// target zone really is the one intended.
func verifyKeyDisjointCopy(options hdfs.ClientOptions, kerberos *krb.Client,
	sourcePath, targetPath, targetKey, wrongKey string) error {

	checked := options
	checked.ExpectedEncryptionKey = targetKey
	client, err := hdfsclient.New(checked)
	if err != nil {
		return fmt.Errorf("connect with ExpectedEncryptionKey=%s: %w", targetKey, err)
	}
	defer client.Close()

	source, err := client.Open(sourcePath)
	if err != nil {
		return fmt.Errorf("open source zone file %s: %w", sourcePath, err)
	}
	plaintext, err := io.ReadAll(source)
	_ = source.Close()
	if err != nil {
		return fmt.Errorf("read source zone file: %w", err)
	}

	writer, err := client.Create(targetPath)
	if err != nil {
		return fmt.Errorf("create in the target zone %s: %w", targetPath, err)
	}
	if _, err := writer.Write(plaintext); err != nil {
		return fmt.Errorf("write into the target zone: %w", err)
	}
	if err := closeWriter(writer); err != nil {
		return fmt.Errorf("close target zone file: %w", err)
	}

	reader, err := client.Open(targetPath)
	if err != nil {
		return fmt.Errorf("reopen target zone file: %w", err)
	}
	landed, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		return fmt.Errorf("read back from the target zone: %w", err)
	}
	if !bytes.Equal(landed, plaintext) {
		return fmt.Errorf("key-disjoint copy round-tripped %d bytes, wrote %d",
			len(landed), len(plaintext))
	}
	fmt.Printf("key-disjoint copy: %d bytes decrypted under the source key "+
		"and re-encrypted under %s\n", len(landed), targetKey)

	// The negative half. Without it the check above passes just as well when
	// ExpectedEncryptionKey is ignored entirely.
	wrong := options
	wrong.ExpectedEncryptionKey = wrongKey
	wrongClient, err := hdfsclient.New(wrong)
	if err != nil {
		return fmt.Errorf("connect with ExpectedEncryptionKey=%s: %w", wrongKey, err)
	}
	defer wrongClient.Close()

	rejected, err := wrongClient.Create(targetPath + ".wrong-key")
	if err == nil {
		_ = closeWriter(rejected)
		return fmt.Errorf(
			"a zone under %s was accepted while expecting %s: the key check did nothing",
			targetKey, wrongKey)
	}
	if !strings.Contains(err.Error(), wrongKey) || !strings.Contains(err.Error(), targetKey) {
		return fmt.Errorf("rejection should name both keys, got: %w", err)
	}
	fmt.Printf("key-disjoint guard: a zone keyed %s was refused when %s was expected\n",
		targetKey, wrongKey)
	return nil
}
