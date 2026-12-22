# Contributing to avroguard

## Sign-off

Every commit needs a Developer Certificate of Origin 1.1 sign-off. Read
<https://developercertificate.org/>, then commit with `git commit -s` so the
`Signed-off-by:` trailer is there. A commit without one cannot be merged —
not as a formality, but because it is the only record that the person who
wrote the code had the right to contribute it.

## Before you open a pull request

Run the gate:

```
ci/check.sh
```

`ci/check.sh` needs network access to the Go module proxy (the modules
`go.mod` pins); for an air-gapped run, fill the module cache first and run
it with `GOPROXY=off`.

It is the same one CI runs, and it prints what it does *not* cover at the end.
Read that list: a change inside it needs a test that a reviewer can point at.

## What a good change looks like here

This package is a security boundary, so the bar is higher than the size of
the code suggests. A change to header, block, decompression or datum checks
needs a test that exercises the *refusal*, not only the happy path: proving
that a valid file still reads says nothing about whether a hostile one is
now accepted. The test helpers bound every read by time and allocation;
use them, because the failures this package prevents are hangs and runaway
memory rather than wrong answers.

- **One thing per pull request.** A fix and a refactor in the same diff means
  the fix cannot be reverted without the refactor.
- **A test that fails without the change.** If you cannot write one, say so in
  the description and explain why; that is a conversation, not a refusal.
- **Keep the API small.** It mirrors `ocf.Decoder` so a call site changes only
  its constructor. A new knob belongs in `Limits`, with a default.
- **Say why in the commit message, not what.** The diff already says what.

## Reporting a vulnerability

Privately, to `security@xogtatech.com`. Please do not open a public issue for
anything exploitable — see SECURITY.md.

## Licence

Contributions are accepted under the Apache License 2.0, the licence this
project is released under. You keep the copyright in what you wrote.
