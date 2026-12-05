module github.com/xogtatech/artio-dr/artio-drd

go 1.26.11

require (
	github.com/colinmarc/hdfs/v2 v2.4.0
	github.com/go-zookeeper/zk v1.0.4
	github.com/hamba/avro/v2 v2.31.0
	github.com/jcmturner/gokrb5/v8 v8.4.4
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
	github.com/xogtatech/thriftsasl v0.0.0
	golang.org/x/crypto v0.11.0 // indirect
	golang.org/x/net v0.12.0 // indirect
	google.golang.org/protobuf v1.31.0 // indirect
)

// The HDFS client is a fork: inotify edit-log streaming, KMS encryption-at-
// rest, and sealed GSSAPI wrap tokens, none of which upstream v2.4.0 has.
// It lived in vendor/ until a dependency upgrade regenerated vendor/ from
// upstream and silently deleted all of it. vendor/ is a cache; a fork is
// source, and this is where the source lives. See third_party/hdfs/PATCHES.md.
replace github.com/colinmarc/hdfs/v2 => ../third_party/hdfs

replace github.com/xogtatech/thriftsasl => ../../thriftsasl
