package hdfs

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// These tests pin the EDEKDecryptor hook onto upstream's transparent
// encryption (kmsGetKey, aesCreateCTRStream, FileReader.Seek): the key the
// decryptor returns, and the file's IV, are what the AES-CTR stream uses, at
// any offset.

type staticEDEKDecryptor struct {
	key  []byte
	err  error
	info FileEncryptionInfo
}

func (decryptor *staticEDEKDecryptor) DecryptEDEK(info FileEncryptionInfo) ([]byte, error) {
	decryptor.info = info
	if decryptor.err != nil {
		return nil, decryptor.err
	}
	return append([]byte(nil), decryptor.key...), nil
}

func encryptedFile(iv []byte) *hdfs.FileEncryptionInfoProto {
	return &hdfs.FileEncryptionInfoProto{
		Suite:                 hdfs.CipherSuiteProto_AES_CTR_NOPADDING.Enum(),
		CryptoProtocolVersion: hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES.Enum(),
		Key:                   []byte("edek"),
		Iv:                    iv,
		KeyName:               proto.String("dr-key"),
		EzKeyVersionName:      proto.String("dr-key@7"),
	}
}

func TestEncryptionStreamUsesKMSKeyAndFileIV(t *testing.T) {
	key := []byte("0123456789abcdef")
	iv := []byte("fedcba9876543210")
	decryptor := &staticEDEKDecryptor{key: key}
	client := &Client{options: ClientOptions{EDEKDecryptor: decryptor}}

	enc, err := client.kmsGetKey(encryptedFile(iv))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := aesCreateCTRStream(19, enc)
	if err != nil {
		t.Fatal(err)
	}
	plaintext := []byte("replicated HDFS payload")
	got := make([]byte, len(plaintext))
	stream.XORKeyStream(got, plaintext)

	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	reference := cipher.NewCTR(block, iv)
	reference.XORKeyStream(make([]byte, 19), make([]byte, 19))
	want := make([]byte, len(plaintext))
	reference.XORKeyStream(want, plaintext)
	if !bytes.Equal(got, want) {
		t.Fatalf("ciphertext %x, want %x", got, want)
	}
	if decryptor.info.KeyName != "dr-key" || decryptor.info.KeyVersionName != "dr-key@7" ||
		string(decryptor.info.EncryptedDataKey) != "edek" || !bytes.Equal(decryptor.info.IV, iv) {
		t.Fatalf("unexpected KMS metadata: %+v", decryptor.info)
	}
}

// Without a decryptor the built-in KMS client is used, and a namenode that
// names no key provider fails the file rather than returning ciphertext.
func TestEncryptionFailsWithoutDecryptorOrKeyProvider(t *testing.T) {
	client := &Client{defaults: &hdfs.FsServerDefaultsProto{}}
	if _, err := client.kmsGetKey(encryptedFile(make([]byte, aes.BlockSize))); err == nil {
		t.Fatal("expected an error with no EDEK decryptor and no key provider")
	}
}

func TestEncryptionFailsWhenTheDecryptorDoes(t *testing.T) {
	client := &Client{options: ClientOptions{EDEKDecryptor: &staticEDEKDecryptor{err: errors.New("kms down")}}}
	_, err := client.kmsGetKey(encryptedFile(make([]byte, aes.BlockSize)))
	if err == nil || !strings.Contains(err.Error(), "kms down") {
		t.Fatalf("err = %v, want the decryptor's error", err)
	}
}

func TestEncryptionRejectsADataKeyOfTheWrongSize(t *testing.T) {
	client := &Client{options: ClientOptions{EDEKDecryptor: &staticEDEKDecryptor{key: []byte("short")}}}
	if _, err := client.kmsGetKey(encryptedFile(make([]byte, aes.BlockSize))); err == nil {
		t.Fatal("a 5-byte data key was accepted")
	}
}

func TestEncryptionRejectsAnUnsupportedSuite(t *testing.T) {
	client := &Client{options: ClientOptions{EDEKDecryptor: &staticEDEKDecryptor{key: []byte("0123456789abcdef")}}}
	info := encryptedFile(make([]byte, aes.BlockSize))
	info.Suite = hdfs.CipherSuiteProto_UNKNOWN.Enum()
	if _, err := client.kmsGetKey(info); err == nil {
		t.Fatal("an unknown cipher suite was accepted")
	}
}

func TestEncryptionStreamDecryptsFromArbitraryReadOffset(t *testing.T) {
	key := []byte("0123456789abcdef")
	iv := []byte("fedcba9876543210")
	client := &Client{options: ClientOptions{EDEKDecryptor: &staticEDEKDecryptor{key: key}}}
	plaintext := []byte("0123456789abcdefghijklmnopqrstuvwxyz")

	enc, err := client.kmsGetKey(encryptedFile(iv))
	if err != nil {
		t.Fatal(err)
	}
	encryptor, err := aesCreateCTRStream(0, enc)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := make([]byte, len(plaintext))
	encryptor.XORKeyStream(ciphertext, plaintext)

	const offset = 19
	decryptor, err := aesCreateCTRStream(offset, enc)
	if err != nil {
		t.Fatal(err)
	}
	got := append([]byte(nil), ciphertext[offset:]...)
	decryptor.XORKeyStream(got, got)
	if !bytes.Equal(got, plaintext[offset:]) {
		t.Fatalf("decrypted %q, want %q", got, plaintext[offset:])
	}
}

func TestEncryptedReaderSeekResetsCipherBetweenBlocks(t *testing.T) {
	client := &Client{options: ClientOptions{EDEKDecryptor: &staticEDEKDecryptor{key: []byte("0123456789abcdef")}}}
	enc, err := client.kmsGetKey(encryptedFile([]byte("fedcba9876543210")))
	if err != nil {
		t.Fatal(err)
	}
	enc.stream, err = aesCreateCTRStream(16, enc)
	if err != nil {
		t.Fatal(err)
	}
	reader := &FileReader{
		client: client,
		info:   encryptionFileInfo{},
		blocks: []*hdfs.LocatedBlockProto{},
		enc:    enc,
		offset: 16,
	}
	if _, err := reader.Seek(32, 0); err != nil {
		t.Fatal(err)
	}
	if reader.enc.stream != nil || reader.offset != 32 {
		t.Fatalf("seek retained stale cipher state: offset=%d stream=%v", reader.offset, reader.enc.stream != nil)
	}
}

// FileInfo.EncryptionInfo is how a caller learns a file's zone without
// reaching into Sys() and the internal proto package.
func TestFileInfoEncryptionInfo(t *testing.T) {
	iv := []byte("fedcba9876543210")
	zoned := newFileInfo(&hdfs.HdfsFileStatusProto{
		FileType:           hdfs.HdfsFileStatusProto_IS_FILE.Enum(),
		Path:               []byte("/zone/f"),
		FileEncryptionInfo: encryptedFile(iv),
	}, "/zone/f")
	info, ok := zoned.EncryptionInfo()
	if !ok || info.KeyName != "dr-key" || info.KeyVersionName != "dr-key@7" || !bytes.Equal(info.IV, iv) {
		t.Fatalf("EncryptionInfo() = %+v, %v", info, ok)
	}
	info.IV[0] ^= 0xff
	if zoned.status.GetFileEncryptionInfo().GetIv()[0] != iv[0] {
		t.Fatal("EncryptionInfo returned a slice aliasing the file status")
	}

	plain := newFileInfo(&hdfs.HdfsFileStatusProto{FileType: hdfs.HdfsFileStatusProto_IS_FILE.Enum()}, "/plain")
	if _, ok := plain.EncryptionInfo(); ok {
		t.Fatal("a file outside any zone reported encryption info")
	}
}

type encryptionFileInfo struct{}

func (encryptionFileInfo) Name() string       { return "encrypted" }
func (encryptionFileInfo) Size() int64        { return 64 }
func (encryptionFileInfo) Mode() os.FileMode  { return 0o644 }
func (encryptionFileInfo) ModTime() time.Time { return time.Time{} }
func (encryptionFileInfo) IsDir() bool        { return false }
func (encryptionFileInfo) Sys() interface{}   { return nil }
