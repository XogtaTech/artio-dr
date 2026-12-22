# Third-party notices

## HDFS client (forked)

`artio-drd` uses a modified copy of `github.com/colinmarc/hdfs/v2`, kept in
`third_party/hdfs` and published as the module
`github.com/xogtatech/artio-dr/third_party/hdfs`. It is distributed under the
MIT License, Copyright (c) 2014 Colin Marc; upstream's `LICENSE.txt` is kept
unchanged in that directory, with an identical copy named `LICENSE` so that the
published Go module (and `artio-drd/vendor/`) carries the MIT text and not this
repository's root `LICENSE`. The changes and the reason for each are listed in
`third_party/hdfs/PATCHES.md`.

Source and license: https://github.com/colinmarc/hdfs

The fork's `internal/protocol/hadoop_common` and `internal/protocol/hadoop_hdfs`
hold Protocol Buffers definitions from Apache Hadoop and the Go code
`protoc-gen-go` generated from them. Apache Hadoop is Copyright 2006 and
onwards The Apache Software Foundation and is distributed under the Apache
License 2.0; each of those files keeps its Apache license header, and the
license text is in `licenses/Apache-2.0.txt`. See `NOTICE`.

Source and license: https://github.com/apache/hadoop

## Apache Hive (test fixture)

`artio-drd/integration/secure-hadoop/hms-server/.../KerberizedHmsServer.java`,
an acceptance-test fixture that is not part of any shipped artefact, follows
the secure-mode start-up sequence of `HiveMetaStore.startBinaryMetastore` in
Apache Hive 4.2.1. Apache Hive is Copyright 2008-2026 The Apache Software Foundation
and is distributed under the Apache License 2.0 (`licenses/Apache-2.0.txt`).
The file's header says what differs from upstream.

Source and license: https://github.com/apache/hive

## Hive Metastore wire format

`artio-drd/internal/hmsthrift` is not generated code. It writes and reads the
few Thrift calls and structs it needs by hand, using the method names, field
ids and types published in Apache Hive's `hive_metastore.thrift` interface
definition (Apache License 2.0). No generated Thrift bindings are included in
this repository; the Java tier uses the `hive-metastore` jar from Maven
Central.

## Go modules linked into artio-drd

The `artio-drd` binary links the modules below. Exact versions are pinned in
`artio-drd/go.mod` and `artio-drd/vendor/modules.txt`, and each module's
license file is kept unchanged under `artio-drd/vendor/<module path>/`, which
is where the source of every module, as built, can be obtained.

| Module | License | Copyright |
|---|---|---|
| `github.com/go-viper/mapstructure/v2` | MIT | Copyright (c) 2013 Mitchell Hashimoto |
| `github.com/go-zookeeper/zk` | BSD-3-Clause | Copyright (c) 2013, Samuel Stauffer |
| `github.com/golang/snappy` | BSD-3-Clause | Copyright (c) 2011 The Snappy-Go Authors |
| `github.com/hashicorp/go-uuid` | MPL-2.0 | Copyright IBM Corp. 2015, 2025 |
| `github.com/jcmturner/aescts/v2` | Apache-2.0 | none stated in its LICENSE |
| `github.com/jcmturner/dnsutils/v2` | Apache-2.0 | none stated in its LICENSE |
| `github.com/jcmturner/gofork` | BSD-3-Clause | Copyright (c) 2009 The Go Authors |
| `github.com/jcmturner/goidentity/v6` | Apache-2.0 | none stated in its LICENSE |
| `github.com/jcmturner/gokrb5/v8` | Apache-2.0 | none stated in its LICENSE |
| `github.com/jcmturner/rpc/v2` | Apache-2.0 | none stated in its LICENSE |
| `github.com/json-iterator/go` | MIT | Copyright (c) 2016 json-iterator |
| `github.com/klauspost/compress` | BSD-3-Clause (some packages MIT or Apache-2.0; see its LICENSE) | Copyright (c) 2012 The Go Authors; Copyright (c) 2019 Klaus Post |
| `github.com/modern-go/concurrent` | Apache-2.0 | none stated in its LICENSE |
| `github.com/modern-go/reflect2` | Apache-2.0 | none stated in its LICENSE |
| `github.com/pkg/errors` | BSD-2-Clause | Copyright (c) 2015, Dave Cheney |
| `github.com/xogtatech/avro/v2` (fork of `github.com/hamba/avro/v2`) | MIT | Copyright (c) 2025 Nicholas Wiersma |
| `github.com/xogtatech/avroguard` | Apache-2.0 | Copyright 2026 Xogta Technologies Limited |
| `github.com/xogtatech/thriftsasl` | Apache-2.0 | Copyright 2026 Xogta Technologies Limited |
| `golang.org/x/crypto` | BSD-3-Clause | Copyright 2009 The Go Authors |
| `golang.org/x/net` | BSD-3-Clause | Copyright 2009 The Go Authors |
| `google.golang.org/protobuf` | BSD-3-Clause | Copyright (c) 2018 The Go Authors |
| `gopkg.in/yaml.v3` | MIT and Apache-2.0 | Copyright 2011-2016 Canonical Ltd.; see its LICENSE |

`github.com/hashicorp/go-uuid` is used unmodified; its source is in
`artio-drd/vendor/github.com/hashicorp/go-uuid` and at
https://github.com/hashicorp/go-uuid.

### NOTICE files of Apache-2.0 modules

`gopkg.in/yaml.v3`:

```
Copyright 2011-2016 Canonical Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

`github.com/xogtatech/avroguard`:

```
avroguard
Copyright 2026 Xogta Technologies Limited

This product includes software developed at Xogta Technologies Limited.

avroguard is an independent implementation of the Avro object container
framing and binary encoding checks, written from the Apache Avro
specification. No source from hamba/avro or Apache Avro was used or copied.
It links hamba/avro (as the XogtaTech fork), golang/snappy and klauspost/compress as ordinary
dependencies; see THIRD_PARTY_NOTICES.md.
```

`github.com/xogtatech/thriftsasl`:

```
thriftsasl
Copyright 2026 Xogta Technologies Limited

This product includes software developed at Xogta Technologies Limited.

thriftsasl is an independent implementation of Thrift's SASL transport
framing, written from the Thrift protocol specification and RFC 4422. No
source from Apache Thrift's Java or Python SASL transports was used or
copied. It links the Apache Thrift Go runtime and gokrb5 as ordinary
dependencies; see THIRD_PARTY_NOTICES.md.
```

## Java tier

The Java and Scala modules depend on Apache Hadoop, Apache Hive, Apache
Spark, Apache Curator, Jackson, SnakeYAML, SLF4J, Logback, the
Prometheus Java client and the AWS SDK for Java, among others, as declared in
the Maven POMs. `mvn dependency:list -DincludeScope=runtime` prints the full
set; each dependency's license is declared in its own POM.
