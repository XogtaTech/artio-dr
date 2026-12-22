module github.com/xogtatech/artio-dr/artio-drd

go 1.26.0

require (
	github.com/go-zookeeper/zk v1.0.4
	github.com/jcmturner/gokrb5/v8 v8.4.4
	// The HDFS client is a fork of github.com/colinmarc/hdfs/v2 v2.12.0 (inotify
	// edit-log streaming, Kerberos integrity/privacy, sealed GSSAPI wrap
	// tokens, encryption-zone options and FileInfo.EncryptionInfo),
	// kept in ../third_party/hdfs under its own module path and required at
	// the commit that holds it. CI fails when ../third_party/hdfs differs from
	// that commit. See third_party/hdfs/PATCHES.md.
	github.com/xogtatech/artio-dr/third_party/hdfs v0.12.0-artio.1
	// The XogtaTech hamba/avro fork (GO-2026-5046/5047/5048 fixed; upstream
	// is archived), under its own module path.
	github.com/xogtatech/avro/v2 v2.32.0
	github.com/xogtatech/avroguard v0.2.1
	github.com/xogtatech/thriftsasl v1.1.0
	gopkg.in/yaml.v3 v3.0.1
)

require (
	github.com/go-viper/mapstructure/v2 v2.4.0 // indirect
	github.com/golang/snappy v1.0.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/klauspost/compress v1.20.2 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
)

require (
	github.com/hashicorp/go-uuid v1.0.4 // indirect
	github.com/jcmturner/aescts/v2 v2.0.0 // indirect
	github.com/jcmturner/dnsutils/v2 v2.0.0 // indirect
	github.com/jcmturner/gofork v1.7.6 // indirect
	github.com/jcmturner/goidentity/v6 v6.0.1 // indirect
	github.com/jcmturner/rpc/v2 v2.0.3 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)
