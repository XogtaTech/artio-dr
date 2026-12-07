package hdfs

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"os"
	"testing"
	"time"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
)

type staticEDEKDecryptor struct {
	key  []byte
	info FileEncryptionInfo
}

func (decryptor *staticEDEKDecryptor) DecryptEDEK(info FileEncryptionInfo) ([]byte, error) {
	decryptor.info = info
	return append([]byte(nil), decryptor.key...), nil
}

func TestEncryptionStreamUsesKMSKeyAndFileIV(t *testing.T) {
	key := []byte("0123456789abcdef")
	iv := []byte("fedcba9876543210")
	decryptor := &staticEDEKDecryptor{key: key}
	client := &Client{options: ClientOptions{EDEKDecryptor: decryptor}}
	info := &hdfs.FileEncryptionInfoProto{
		Suite:                 hdfs.CipherSuiteProto_AES_CTR_NOPADDING.Enum(),
		CryptoProtocolVersion: hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES.Enum(),
		Key:                   []byte("edek"),
		Iv:                    iv,
		KeyName:               stringPointer("dr-key"),
		EzKeyVersionName:      stringPointer("dr-key@7"),
	}

	stream, err := client.newEncryptionStream(info, 19)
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
	if decryptor.info.KeyName != "dr-key" || decryptor.info.KeyVersionName != "dr-key@7" {
		t.Fatalf("unexpected KMS metadata: %+v", decryptor.info)
	}
}

func TestEncryptionStreamFailsWithoutKMSDecryptor(t *testing.T) {
	client := &Client{}
	_, err := client.newEncryptionStream(&hdfs.FileEncryptionInfoProto{
		Suite:                 hdfs.CipherSuiteProto_AES_CTR_NOPADDING.Enum(),
		CryptoProtocolVersion: hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES.Enum(),
		Iv:                    make([]byte, aes.BlockSize),
	}, 0)
	if err == nil {
		t.Fatal("expected missing EDEK decryptor error")
	}
}

func TestEncryptionStreamDecryptsFromArbitraryReadOffset(t *testing.T) {
	key := []byte("0123456789abcdef")
	iv := []byte("fedcba9876543210")
	client := &Client{options: ClientOptions{EDEKDecryptor: &staticEDEKDecryptor{key: key}}}
	info := &hdfs.FileEncryptionInfoProto{
		Suite:                 hdfs.CipherSuiteProto_AES_CTR_NOPADDING.Enum(),
		CryptoProtocolVersion: hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES.Enum(),
		Key:                   []byte("edek"),
		Iv:                    iv,
	}
	plaintext := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	encryptor, err := client.newEncryptionStream(info, 0)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := make([]byte, len(plaintext))
	encryptor.XORKeyStream(ciphertext, plaintext)

	const offset = 19
	decryptor, err := client.newEncryptionStream(info, offset)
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
	info := &hdfs.FileEncryptionInfoProto{Iv: []byte("fedcba9876543210")}
	stream, err := client.newEncryptionStream(&hdfs.FileEncryptionInfoProto{
		Suite:                 hdfs.CipherSuiteProto_AES_CTR_NOPADDING.Enum(),
		CryptoProtocolVersion: hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES.Enum(),
		Key:                   []byte("edek"),
		Iv:                    info.Iv,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	reader := &FileReader{info: encryptionFileInfo{}, encryption: info, crypto: stream, offset: 16}
	if _, err := reader.Seek(32, 0); err != nil {
		t.Fatal(err)
	}
	if reader.crypto != nil || reader.offset != 32 {
		t.Fatalf("seek retained stale cipher state: offset=%d crypto=%v", reader.offset, reader.crypto != nil)
	}
}

type encryptionFileInfo struct{}

func (encryptionFileInfo) Name() string       { return "encrypted" }
func (encryptionFileInfo) Size() int64        { return 64 }
func (encryptionFileInfo) Mode() os.FileMode  { return 0o644 }
func (encryptionFileInfo) ModTime() time.Time { return time.Time{} }
func (encryptionFileInfo) IsDir() bool        { return false }
func (encryptionFileInfo) Sys() interface{}   { return nil }

func stringPointer(value string) *string {
	return &value
}
