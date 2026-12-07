module github.com/xogtatech/artio-dr/artio-drd

go 1.26.11

require (
	github.com/go-zookeeper/zk v1.0.4
	github.com/hamba/avro/v2 v2.31.0
	github.com/jcmturner/gokrb5/v8 v8.4.4
	github.com/xogtatech/artio-dr/third_party/hdfs v0.0.0-00010101000000-000000000000
	github.com/xogtatech/thriftsasl v0.0.0-20261207060430-6ab6092698c6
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
	github.com/hashicorp/go-uuid v1.0.3 // indirect
	github.com/jcmturner/aescts/v2 v2.0.0 // indirect
	github.com/jcmturner/dnsutils/v2 v2.0.0 // indirect
	github.com/jcmturner/gofork v1.7.6 // indirect
	github.com/jcmturner/goidentity/v6 v6.0.1 // indirect
	github.com/jcmturner/rpc/v2 v2.0.3 // indirect
	golang.org/x/crypto v0.11.0 // indirect
	golang.org/x/net v0.12.0 // indirect
	google.golang.org/protobuf v1.31.0 // indirect
)

// The HDFS client is a fork of github.com/colinmarc/hdfs/v2 v2.4.0: inotify
// edit-log streaming, KMS encryption-at-rest, and sealed GSSAPI wrap tokens,
// none of which upstream has. It lives in ../third_party/hdfs under its own
// module path, so it is required like any other module and go install of
// artio-drd needs no replace. See third_party/hdfs/PATCHES.md.
replace github.com/xogtatech/artio-dr/third_party/hdfs => ../third_party/hdfs
