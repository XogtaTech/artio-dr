# avroguard

A bounds-checking pre-validator for Avro object container files, in front of
[hamba/avro][hamba].

**This is a stopgap.** `github.com/hamba/avro/v2` v2.31.0, the newest
release, carries three advisories with no fixed version:

| Advisory | What an input can do to the decoder |
|---|---|
| [GO-2026-5046][5046] | CPU exhaustion: an array or map block count of 2^62 followed by end of input spins a core |
| [GO-2026-5047][5047] | Integer overflow: a MinInt64 count negates to itself, cumulative counts overflow, a negative size reaches `make()` and panics |
| [GO-2026-5048][5048] | Unbounded map allocation: no equivalent of `MaxSliceAllocSize` for maps, in one block or across many |

The library's container reader (`ocf.Decoder`) adds two more that no
advisory names: it allocates whatever block size the file declares before a
byte of the block has arrived, and it decompresses deflate and zstandard
blocks without a ceiling.

If you decode Avro you did not write — a feed from a customer, a manifest
from a store you read but do not control — this package checks every byte
before hamba sees it. When hamba ships the fixes, you should stop using it
(see [When to drop it](#when-to-drop-it)).

[hamba]: https://github.com/hamba/avro
[5046]: https://pkg.go.dev/vuln/GO-2026-5046
[5047]: https://pkg.go.dev/vuln/GO-2026-5047
[5048]: https://pkg.go.dev/vuln/GO-2026-5048

**Status:** pre-1.0; the latest release is v0.2.0 (`go get github.com/xogtatech/avroguard@v0.2.0`). Go 1.25 or newer.
Used by Artio's custody file reader, its file extractor and its DR
replicator's Iceberg manifest reader.

## Install

```
go get github.com/xogtatech/avroguard
```

## Use

The `Decoder` mirrors `ocf.Decoder`, so a call site changes only its
constructor:

```go
dec, err := avroguard.NewDecoder(r, avroguard.Limits{
    MaxValueBytes: 1 << 20,   // one string, bytes or fixed value
    MaxBlockBytes: 64 << 20,  // one block, stored and decompressed
})
if err != nil {
    return err // a bad header: errors.Is(err, avroguard.ErrMalformed) or ErrLimit
}
defer dec.Close() // releases the decompressor, not r

for dec.HasNext() {
    var rec map[string]any
    if err := dec.Decode(&rec); err != nil {
        return err
    }
    // ...
}
if err := dec.Error(); err != nil {
    return err
}
```

`Schema()`, `Metadata()` and `Codec()` report what the header said.

Every error is either `ErrLimit` (the file exceeds a ceiling you can raise)
or `ErrMalformed` (the file is not valid Avro), checkable with `errors.Is`,
or a read error from `r`. A panic inside hamba is recovered and returned as
`ErrMalformed`, so a defect nobody foresaw is an error, not a crashed
worker.

## What it does

It owns everything from the file's first byte to the start of a datum:

1. **Header.** Magic, metadata and sync marker are parsed here, within
   `MaxHeaderBytes`, with at most `MaxMetaEntries` keys. Schema text nested
   deeper than `MaxSchemaDepth` is refused before the (recursive) schema
   parser sees it, and the schema is parsed into a cache of its own rather
   than hamba's global one, which would grow without end across files with
   distinct type names. A `fixed` larger than `MaxValueBytes` is refused.
2. **Blocks.** The record count and size must be non-negative and within
   `MaxBlockRecords` and `MaxBlockBytes`; storage grows as bytes arrive, not
   to the size declared. The sync marker must match.
3. **Decompression.** deflate, snappy and zstandard, each with a ceiling of
   `MaxBlockBytes` on the output. snappy's CRC is checked.
4. **Datum walk.** Every record in the block is walked against the schema —
   every length, count, union branch, enum index, boolean byte, int range and
   nesting level — and the block must end exactly where its last record
   does. Nothing is built.
5. **Decode.** Only then does hamba decode the block, under a dedicated
   `avro.Config` (never the global default) with `MaxByteSliceSize` and
   `MaxSliceAllocSize` set from `MaxValueBytes` and `MaxItems`.

### Which check answers which advisory

- **GO-2026-5046.** Each array and map block count is walked against the
  bytes of the block before hamba loops over it. A count over `MaxItems` is
  refused outright; a smaller one must be followed by that many items that
  are really there. Items that occupy no bytes — `null`, `fixed(0)`, a
  record with no fields — draw on `MaxZeroWidth` per block, so the walk's own
  work is proportional to the block's size.
- **GO-2026-5047.** A MinInt64 count is refused rather than negated; the sum
  of a collection's block counts is bounded by `MaxItems` before it is added;
  block counts and sizes must be non-negative; and an explicit collection
  block size must equal the bytes its items occupy (hamba's skip path trusts
  it).
- **GO-2026-5048.** Map entries are bounded by `MaxItems`, summed across all
  of the map's blocks, and hamba's own slice bounds are set.
- **The container reader.** `MaxBlockBytes`, `MaxHeaderBytes` and
  decompression ceilings, as above.

### Limits and defaults

A zero field in `Limits` takes its default from `DefaultLimits()`:

| Field | Default | Bounds |
|---|---|---|
| `MaxHeaderBytes` | 32 MiB | the header, schema included (an Iceberg manifest carries the table schema and partition spec there) |
| `MaxMetaEntries` | 1,024 | header metadata keys (each key at most 4 KiB, always) |
| `MaxBlockBytes` | 64 MiB | one block, stored and decompressed |
| `MaxBlockRecords` | 4,194,304 | records one block may declare |
| `MaxValueBytes` | 16 MiB | one string, bytes or fixed value |
| `MaxItems` | 4,194,304 | elements of one array or map, across its blocks |
| `MaxDepth` | 128 | nesting of one datum (a recursive schema is legal; unbounded recursive data is how a stack is exhausted) |
| `MaxSchemaDepth` | 512 | JSON nesting of the schema text |
| `MaxZeroWidth` | 1,048,576 | values per block that occupy no bytes |
| `MaxEmptyBlocks` | 1,024 | blocks in the whole file that declare no records (they bypass every per-record bound; an endless run of them would keep `HasNext` reading) |
| `MaxBlocks` | unlimited | blocks in the whole file, empty or not |
| `MaxRecords` | unlimited | records in the whole file |
| `MaxTotalBytes` | unlimited | decompressed bytes in the whole file, plus the stored bytes of empty blocks — set it if you keep every record in memory |

The defaults are generous for real files: Iceberg targets 8 MiB manifests,
Avro writers cut blocks at 16 KiB to 1 MiB, and a tabular extract has
string columns, not 16 MiB blobs. Tighten what you know about your input.

## What the tests prove, and what they do not

`avroguard_test.go` builds hostile files by hand — byte by byte, saying
exactly what a hostile writer would — for every advisory pattern above, for
decompression bombs in all three codecs, and for the framing faults around
them. Each read is bounded at 5 seconds and 256 MiB of allocation, because
the failures in question are hangs and runaway memory rather than wrong
answers. `FuzzDecoder` holds arbitrary bytes to the same bounds, seeded with
valid files of every codec. Well-formed files of every codec and every
schema type still round-trip.

That proves this package **refuses** those patterns. It does not prove that
hamba v2.31.0 would hang, overflow or exhaust memory on each one of them:
several inputs are refused because they are malformed, not because each was
shown to break the library. The guard is deliberately stricter than the
advisories.

Nor is it a substitute for the fix. Inputs the advisories describe cannot
reach hamba through this package; a defect in hamba that nobody has
described yet might.

## When to drop it

The fixes for all three advisories were published in the
[`github.com/iskorotkov/avro/v2`][fork] fork at v2.33.0, which also adds an
opt-in `Config.MaxMapAllocSize` — opt-in, so upgrading alone does not
mitigate GO-2026-5048. `github.com/hamba/avro/v2` itself has no fixed
release as of this writing.

Drop this package when all of these are true:

- the module you decode with has a release that fixes GO-2026-5046, 5047 and
  5048, and `govulncheck` no longer reports them;
- you set `MaxMapAllocSize`, `MaxSliceAllocSize` and `MaxByteSliceSize` on a
  config of your own (not `avro.DefaultConfig`);
- you have checked that its container reader no longer allocates a declared
  block size up front and bounds decompressed output — those are not part of
  the advisories, so a fixed release need not have changed them. If it has
  not, keep the guard, or at least its framing half.

### The XogtaTech fork

This module's own builds and tests decode with
[`github.com/xogtatech/avro/v2`][xfork] `v2.31.0-artio.2`: upstream v2.31.0
plus the three advisory fixes backported from the fork above, module path
unchanged. `go.mod` selects it with

```
replace github.com/hamba/avro/v2 => github.com/xogtatech/avro/v2 v2.31.0-artio.2
```

and `govulncheck` is clean. A `replace` applies only in the main module, so
it does not reach you through `go get`: add the same line to your own
`go.mod` to decode with the fixed code. avroguard still compiles and works
against plain hamba v2.31.0; the guard does not depend on the fork.

[fork]: https://github.com/iskorotkov/avro
[xfork]: https://github.com/XogtaTech/avro

## Limits of this package

- **Reading only.** Writing Avro is hamba's `ocf.Encoder`, unchanged; a file
  you write yourself is not hostile.
- **Object container files only.** Single-object encoding and bare datums
  are not covered; hamba's `avro.Unmarshal` on untrusted bytes is still
  exposed to the advisories.
- **Codecs:** null, deflate, snappy, zstandard. bzip2 and xz are refused as
  unknown, which is what hamba does too.
- **Every block is walked once before it is decoded**, so a read costs a
  little more than hamba alone. The walk builds nothing.

## License

Apache 2.0.

## Security

Report vulnerabilities to security@xogtatech.com; see [SECURITY.md](SECURITY.md).

## Checks

```bash
ci/check.sh
```

gofmt, vet, build, `go test -race` and a short fuzz run. It prints, on
success, the list of things it does not cover. CI runs it on the oldest Go
`go.mod` allows and on the current release, and runs `govulncheck`
separately; any reachable vulnerability fails the job. GO-2026-5046/5047/5048
are closed by the fork's `replace` (see [The XogtaTech
fork](#the-xogtatech-fork)).
