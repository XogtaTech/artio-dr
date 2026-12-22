# Third-party notices

## Direct dependencies

| Module | Version | Licence |
|---|---|---|
| `github.com/xogtatech/avro/v2` | v2.32.0 (fork of `github.com/hamba/avro/v2` v2.31.0 with the advisory fixes) | MIT |
| `github.com/golang/snappy` | v1.0.0 | BSD-3-Clause |
| `github.com/klauspost/compress` | v1.20.2 | BSD-3-Clause (zstd), Apache-2.0 and others per package |

`hamba/avro` parses the schema and decodes every record once this package
has checked the block. Copyright Nicholas Wiersma.

`golang/snappy` and `klauspost/compress` (its `zstd` package) decompress
snappy and zstandard blocks under this package's output ceiling. Copyright
The Snappy-Go Authors, The Go Authors and Klaus Post.

All three are compatible with Apache-2.0 redistribution; a binary built with
them needs their notices to travel with it.

## What this file is not

A transitive audit. `hamba/avro` pulls `json-iterator/go`,
`modern-go/reflect2` and others. `go mod graph` is the authority on the full
set, and a binary distributor should run it.
