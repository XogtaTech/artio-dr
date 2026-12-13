# Security Policy

## Supported versions

`main` is where fixes land. This package is pre-1.0 and has no tagged
releases yet; pin a commit (a pseudo-version) and read the diff before
moving.

## Reporting a vulnerability

**Email: security@xogtatech.com** (PGP available on request).

Please do not open a public issue for anything exploitable. We aim to
acknowledge within 3 business days and to publish a fix within 90 days,
sooner for something being exploited. Reporters are credited unless they
ask not to be.

There is no bug bounty.

## What counts here

This package exists to stand between untrusted Avro container files and
`github.com/hamba/avro/v2` v2.31.0, which carries three advisories with no
fixed release: GO-2026-5046 (CPU exhaustion), GO-2026-5047 (integer
overflow) and GO-2026-5048 (unbounded map allocation). Its whole value is
that a file it accepts cannot reach those defects. So, in scope:

- **Any input that gets past the guard and then hangs, panics, overflows or
  allocates without bound inside hamba.** That is the bug this package is
  for, whether or not it matches one of the three advisories.
- **Any input that makes the guard itself do work or allocate out of
  proportion to the bytes it has read** — a declared size or count that is
  trusted before the data behind it has arrived.
- **A limit that is documented but not enforced**, or enforced on one codec
  and not another.

Out of scope: defects in hamba/avro, snappy or klauspost/compress that this
package does not let an input reach — report those upstream. A file refused
because it is larger than a limit the caller chose is the package working.

## The advisories, and govulncheck

`govulncheck` reports GO-2026-5046/5047/5048 as reachable here, and they
are: this package calls hamba's decoder, after it has checked the block.
The CI `govulncheck` job reports them as a warning because no upgrade
exists; any reachable vulnerability that does have a fixed release fails
the job. See the README for which check answers which advisory, and for
when this package should be dropped.
