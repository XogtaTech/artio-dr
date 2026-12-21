package main

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/icebergrepl"
)

func TestIcebergConfigIsDecodedStrictly(t *testing.T) {
	var pair icebergrepl.Config
	if err := decodeStrict("source: {catalog: {kind: glue}}\ntarget: {namespaceSuffix: _dr}\nstateFile: /var/lib/s\n", &pair); err != nil {
		t.Fatalf("a valid pair config was refused: %v", err)
	}
	if err := decodeStrict("source: {catalog: {kind: glue}}\nstatefile: /var/lib/s\n", &pair); err == nil ||
		!strings.Contains(err.Error(), "statefile") {
		t.Fatalf("err = %v, want the misspelt key named", err)
	}
	var estate icebergrepl.EstateConfig
	if err := decodeStrict("self: aws\nclouds: {aws: {catalog: {kind: glue}, stor: {kind: s3}}}\n", &estate); err == nil ||
		!strings.Contains(err.Error(), "stor") {
		t.Fatalf("err = %v, want the misspelt key named", err)
	}
}
