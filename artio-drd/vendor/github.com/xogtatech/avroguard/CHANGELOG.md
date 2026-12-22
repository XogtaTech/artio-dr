# Changelog

## v0.2.1 — 2026-12-22

### Fixed

- `go install` and `go get` of a module that requires avroguard now get the
  advisory fixes, with no `replace` (iteration-17 low "avro replace blocks
  `go install @version`"). avroguard decodes with
  `github.com/xogtatech/avro/v2` v2.32.0, the XogtaTech fork of hamba/avro
  under its own module path, required like any module. Upstream hamba/avro is
  archived with no fixed release. `Decoder.Schema` now returns
  `github.com/xogtatech/avro/v2`'s `Schema`; a caller that names the type
  changes its import from `github.com/hamba/avro/v2`. Nothing else changes.

## v0.2.0 — 2026-12-21

### Security

- Empty blocks no longer bypass the file-wide bounds. A block that declares no
  records is now counted before its bytes are read: `Limits.MaxEmptyBlocks`
  (default 1,024 per file) bounds them, their stored bytes count toward
  `MaxTotalBytes`, and the new `Limits.MaxBlocks` (zero: unlimited) bounds
  blocks of any kind. Previously an endless stream of empty blocks kept
  `HasNext` reading without ever yielding a record or tripping `MaxRecords` or
  `MaxTotalBytes`; it now stops with `ErrLimit` after a bounded read.
