# Changelog

## v0.2.0 — 2026-12-21

### Security

- Empty blocks no longer bypass the file-wide bounds. A block that declares no
  records is now counted before its bytes are read: `Limits.MaxEmptyBlocks`
  (default 1,024 per file) bounds them, their stored bytes count toward
  `MaxTotalBytes`, and the new `Limits.MaxBlocks` (zero: unlimited) bounds
  blocks of any kind. Previously an endless stream of empty blocks kept
  `HasNext` reading without ever yielding a record or tripping `MaxRecords` or
  `MaxTotalBytes`; it now stops with `ErrLimit` after a bounded read.
