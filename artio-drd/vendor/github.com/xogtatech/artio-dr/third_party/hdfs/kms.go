package hdfs

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/pkg/errors"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	spnego "github.com/jcmturner/gokrb5/v8/spnego"
)

const (
	kmsSchemeHTTP  = "kms://http@"
	kmsSchemeHTTPS = "kms://https@"

	defaultKMSHTTPTimeout = 30 * time.Second
	maxKMSResponseBytes   = 1 << 20 // 1 MiB
)

func (c *Client) kmsAuth(rawURL string) error {
	if c.options.KerberosClient == nil {
		u, err := url.Parse(rawURL)
		if err != nil {
			return err
		}
		q := u.Query()
		q.Set("user.name", c.options.User)
		u.RawQuery = q.Encode()
		rawURL = u.String()
	}

	req, err := http.NewRequest("OPTIONS", rawURL, nil)
	if err != nil {
		return err
	}

	var resp *http.Response
	if c.options.KerberosClient != nil {
		kHttp := spnego.NewClient(c.options.KerberosClient, c.http, "")
		resp, err = kHttp.Do(req)
	} else {
		resp, err = c.http.Do(req)
	}
	if err != nil {
		return err
	}
	// Drain up to a bounded amount so the underlying HTTP keep-alive
	// connection can be reused.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxKMSResponseBytes))
	resp.Body.Close()

	if resp.StatusCode != 200 {
		return fmt.Errorf("bad kms auth status: %v", resp.StatusCode)
	}
	return nil
}

// parse uri like kms://https@kms01.example.com;kms02.example.com:9600/kms
func kmsParseProviderUri(uri string) ([]string, error) {
	original_uri := uri

	if uri == "" {
		return nil, errors.New("KeyProviderUri empty. not configured on server ?")
	}

	var urls []string
	var proto string
	if strings.HasPrefix(uri, kmsSchemeHTTPS) {
		proto = "https://"
		uri = uri[len(kmsSchemeHTTPS):]
	}
	if proto == "" && strings.HasPrefix(uri, kmsSchemeHTTP) {
		proto = "http://"
		uri = uri[len(kmsSchemeHTTP):]
	}
	if proto == "" {
		return nil, fmt.Errorf("not supported uri %v", original_uri)
	}

	port := ":9600" // default kms port
	path := ""      // default path

	parts := strings.Split(uri, ";")
	for i, s := range parts {
		path_index := strings.Index(s, "/")
		if path_index > -1 {
			path = strings.TrimRight(s[path_index:], "/")
			s = s[:path_index]
		}
		// Handle IPv6 bracketed hosts like [::1]:9600 without splitting on IPv6 colons.
		port_index := -1
		if strings.HasPrefix(s, "[") {
			if closeBracket := strings.Index(s, "]"); closeBracket > 0 && closeBracket+1 < len(s) && s[closeBracket+1] == ':' {
				port_index = closeBracket + 1
			}
		} else {
			port_index = strings.Index(s, ":")
		}
		if port_index > -1 {
			port = s[port_index:]
			s = s[:port_index]
		}
		if s == "" || ((path_index > -1 || port_index > -1) && i+1 != len(parts)) {
			return nil, fmt.Errorf("bad uri: %v", original_uri)
		}
		urls = append(urls, proto+s)
	}

	for i := range urls {
		urls[i] += port
		urls[i] += path
	}

	return urls, nil
}

// kmsUrl parse KeyProviderUri to list of URL's
func (c *Client) kmsUrl(einfo *hdfs.FileEncryptionInfoProto) ([]string, error) {
	defaults, err := c.fetchDefaults()
	if err != nil {
		return nil, err
	}

	urls, err := kmsParseProviderUri(defaults.GetKeyProviderUri())
	if err != nil {
		return nil, err
	}

	// Reorder urls. Simple method to round robin calls across em.
	rand.Shuffle(len(urls), func(i, j int) { urls[i], urls[j] = urls[j], urls[i] })

	escapedVersion := url.PathEscape(einfo.GetEzKeyVersionName())
	for i := range urls {
		urls[i] = urls[i] + "/v1/keyversion/" + escapedVersion + "/_eek?eek_op=decrypt"
	}

	return urls, nil
}

func (c *Client) kmsRequest(rawURL string, requestBody []byte) ([]byte, int, error) {
	resp, err := c.http.Post(rawURL, "application/json", bytes.NewReader(requestBody))
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	limited := io.LimitReader(resp.Body, maxKMSResponseBytes+1)
	responseBody, err := io.ReadAll(limited)
	if err != nil {
		return nil, 0, err
	}
	if len(responseBody) > maxKMSResponseBytes {
		return nil, 0, fmt.Errorf("KMS response exceeds maximum size (%d bytes)", maxKMSResponseBytes)
	}

	return responseBody, resp.StatusCode, nil
}

func (c *Client) kmsDecrypt(rawURL string, requestBody []byte) ([]byte, error) {
	responseBody, statusCode, err := c.kmsRequest(rawURL, requestBody)
	if err != nil {
		return nil, err
	}

	if statusCode == 401 {
		err = c.kmsAuth(rawURL)
		if err != nil {
			return nil, err
		}
		// retry with cookie
		responseBody, statusCode, err = c.kmsRequest(rawURL, requestBody)
		if err != nil {
			return nil, err
		}
	}

	if statusCode != 200 {
		// On error, kms respond with error message in JSON object.
		type Exception struct {
			RemoteException struct {
				Message string `json:"message"`
			}
		}
		var kmsException Exception
		if err = json.Unmarshal(responseBody, &kmsException); err == nil && kmsException.RemoteException.Message != "" {
			errorMessage := kmsException.RemoteException.Message
			err = errors.New(errorMessage)
		} else {
			err = fmt.Errorf("unexpected response code from KMS: %v", statusCode)
		}
		return nil, err
	}

	type KmsResponse struct {
		Key string `json:"material"`
	}
	var kmsResponseJson KmsResponse
	if err = json.Unmarshal(responseBody, &kmsResponseJson); err != nil {
		return nil, err
	}

	// Accept both unpadded and '='-padded base64url encodings from KMS.
	material := strings.TrimRight(kmsResponseJson.Key, "=")
	key, err := base64.RawURLEncoding.DecodeString(material)
	if err != nil {
		return nil, err
	}
	switch len(key) {
	case 16, 24, 32: // AES-128, AES-192, AES-256
	default:
		return nil, fmt.Errorf("unexpected key size from KMS: %v", len(key))
	}

	return key, nil
}

func (c *Client) kmsGetKey(einfo *hdfs.FileEncryptionInfoProto) (*transparentEncryptionInfo, error) {
	if einfo.GetCryptoProtocolVersion() != hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES {
		return nil, fmt.Errorf("not supported CryptoProtocolVersion %v", einfo.GetCryptoProtocolVersion())
	}
	if einfo.GetSuite() != hdfs.CipherSuiteProto_AES_CTR_NOPADDING {
		return nil, fmt.Errorf("not supported CipherSuiteProto %v", einfo.GetSuite())
	}

	if c.options.EDEKDecryptor != nil {
		return c.decryptEDEK(einfo)
	}

	urls, err := c.kmsUrl(einfo)
	if err != nil {
		return nil, errors.Wrap(err, "fail to get KMS address")
	}

	requestBody, err := json.Marshal(map[string]string{
		"material": base64.URLEncoding.EncodeToString(einfo.GetKey()),
		"iv":       base64.URLEncoding.EncodeToString(einfo.GetIv()),
		"name":     einfo.GetKeyName(),
	})
	if err != nil {
		return nil, err
	}

	var key []byte
	for _, u := range urls {
		key, err = c.kmsDecrypt(u, requestBody)
		if err == nil {
			break
		}
	}

	if err != nil {
		return nil, errors.Wrap(err, "kms")
	}

	return &transparentEncryptionInfo{
		key: key,
		iv:  einfo.GetIv(),
	}, nil
}

// decryptEDEK resolves the file's data key through ClientOptions.EDEKDecryptor
// rather than the built-in KMS client.
func (c *Client) decryptEDEK(einfo *hdfs.FileEncryptionInfoProto) (*transparentEncryptionInfo, error) {
	key, err := c.options.EDEKDecryptor.DecryptEDEK(fileEncryptionInfo(einfo))
	if err != nil {
		return nil, errors.Wrap(err, "decrypt EDEK")
	}
	switch len(key) {
	case 16, 24, 32: // AES-128, AES-192, AES-256
	default:
		return nil, fmt.Errorf("unexpected data key size from EDEK decryptor: %v", len(key))
	}

	return &transparentEncryptionInfo{
		key: key,
		iv:  einfo.GetIv(),
	}, nil
}

// fileEncryptionInfo copies the namenode's proto into the exported form, so a
// caller never holds slices that alias the client's.
func fileEncryptionInfo(einfo *hdfs.FileEncryptionInfoProto) FileEncryptionInfo {
	return FileEncryptionInfo{
		KeyName:          einfo.GetKeyName(),
		KeyVersionName:   einfo.GetEzKeyVersionName(),
		IV:               append([]byte(nil), einfo.GetIv()...),
		EncryptedDataKey: append([]byte(nil), einfo.GetKey()...),
	}
}

// checkEncryptionZone enforces ClientOptions.RequireEncryption and
// ClientOptions.ExpectedEncryptionKey for a file being created or appended.
func (c *Client) checkEncryptionZone(einfo *hdfs.FileEncryptionInfoProto) error {
	if einfo == nil {
		if c.options.RequireEncryption {
			return errors.New("target is not inside an HDFS encryption zone")
		}
		return nil
	}
	return c.checkEncryptionKey(einfo)
}

// checkEncryptionKey enforces ClientOptions.ExpectedEncryptionKey.
func (c *Client) checkEncryptionKey(einfo *hdfs.FileEncryptionInfoProto) error {
	expected := c.options.ExpectedEncryptionKey
	if expected == "" || einfo.GetKeyName() == expected {
		return nil
	}
	return fmt.Errorf("encryption zone uses key %q, not the expected %q",
		einfo.GetKeyName(), expected)
}
