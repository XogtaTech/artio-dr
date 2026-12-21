package iceberg

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/safepath"
)

// Rewrite maps every location under one prefix to another.
//
// A location is the rule's when its scheme and authority are exactly the
// prefix's and the match ends at a segment boundary: with a prefix of
// "s3://src/warehouse", "s3://src/warehouse-evil/t" is a different directory
// and is left alone, never turned into ".../mirror-evil/t". The path after the
// prefix is checked segment by segment (safepath), the same rule the metastore
// rewrite applies, and never cleaned: a "..", ".", empty segment, separator or
// backslash inside a segment, percent-encoded traversal or double encoding
// makes the rewrite an error, so text that follows the prefix cannot steer a
// location outside the target. A trailing "/" on either side is not part of
// the match.
type Rewrite struct {
	From string
	To   string
}

// Rewrites is a set of prefix maps. The longest source prefix that owns a
// location wins, so a table's own location can map to where its catalog wants
// it while everything else in the bucket maps under a replica prefix.
type Rewrites []Rewrite

// UnsafeLocation is the refusal: a location a rule owns whose path would step
// outside the target. It wraps the safepath.Error that names the problem.
type UnsafeLocation struct {
	Location string
	Err      error
}

func (e *UnsafeLocation) Error() string {
	return fmt.Sprintf("refusing to rewrite Iceberg location %q: %v", e.Location, e.Err)
}

func (e *UnsafeLocation) Unwrap() error { return e.Err }

// IsUnsafeLocation reports whether err is, or wraps, a refused location.
func IsUnsafeLocation(err error) bool {
	var unsafe *UnsafeLocation
	var refusal *safepath.Error
	return errors.As(err, &unsafe) || errors.As(err, &refusal)
}

// Validate checks every rule's own prefixes — Artio's configuration, or a
// placement the target catalog answered with — and refuses one whose path is
// not a clean segment list. Nothing is cleaned.
func (rs Rewrites) Validate() error {
	for _, r := range rs {
		for _, prefix := range []string{r.From, r.To} {
			rest, ok := safepath.PathPart(prefix)
			if !ok {
				return fmt.Errorf("location prefix %q is not scheme://authority[/path], scheme:/path or an absolute path", prefix)
			}
			if _, err := safepath.Segments(rest, true); err != nil {
				return fmt.Errorf("location prefix: %w", safepath.Relabel(err, prefix))
			}
		}
	}
	return nil
}

// trimmed drops a trailing "/" so every prefix ends where a segment does; a
// prefix that is only a scheme and authority keeps no slash at all.
func trimmed(prefix string) string {
	if t := strings.TrimRight(prefix, "/"); t != "" && !strings.HasSuffix(t, ":") {
		return t
	}
	return prefix
}

// ordered is the rules longest source prefix first, empty ones dropped.
func (rs Rewrites) ordered() Rewrites {
	out := make(Rewrites, 0, len(rs))
	for _, r := range rs {
		if trimmed(r.From) != "" {
			out = append(out, r)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return len(trimmed(out[i].From)) > len(trimmed(out[j].From)) })
	return out
}

// Apply rewrites one location. A string no rule owns comes back unchanged; one
// a rule owns whose path is unsafe is an *UnsafeLocation error.
func (rs Rewrites) Apply(s string) (string, error) {
	out, _, err := rs.ordered().apply(s)
	return out, err
}

func (rs Rewrites) apply(s string) (string, bool, error) {
	for _, r := range rs {
		from := trimmed(r.From)
		to := trimmed(r.To)
		if s == from {
			return to, true, nil
		}
		if !strings.HasPrefix(s, from+"/") {
			continue
		}
		rest := s[len(from):]
		if _, err := safepath.Segments(rest, true); err != nil {
			return "", false, &UnsafeLocation{Location: s, Err: safepath.Relabel(err, s)}
		}
		return to + rest, true, nil
	}
	return s, false, nil
}

// RewriteJSON rewrites every location in a JSON document — a table's metadata
// file, or a schema — exactly as Apply rewrites one.
//
// Each string literal is decoded before it is matched, so a location written
// with JSON escapes ("\/", ".") is judged by what a reader of the
// document will see, not by its spelling; a literal no rule owns is copied
// byte for byte, so the rest of the document is untouched. Any owned location
// that is unsafe makes the whole document an error: a partial rewrite would
// replay the rest.
func (rs Rewrites) RewriteJSON(body []byte) ([]byte, error) {
	rules := rs.ordered()
	var out bytes.Buffer
	out.Grow(len(body))
	for i := 0; i < len(body); {
		if body[i] != '"' {
			out.WriteByte(body[i])
			i++
			continue
		}
		end, err := stringEnd(body, i)
		if err != nil {
			return nil, err
		}
		literal := body[i:end]
		var value string
		if err := json.Unmarshal(literal, &value); err != nil {
			return nil, fmt.Errorf("iceberg: JSON string at byte %d: %w", i, err)
		}
		rewritten, owned, err := rules.apply(value)
		if err != nil {
			return nil, err
		}
		if !owned {
			out.Write(literal)
		} else if err := writeJSONString(&out, rewritten); err != nil {
			return nil, err
		}
		i = end
	}
	return out.Bytes(), nil
}

// stringEnd returns the index just past the JSON string literal that opens at
// start.
func stringEnd(body []byte, start int) (int, error) {
	for j := start + 1; j < len(body); j++ {
		switch body[j] {
		case '\\':
			j++
		case '"':
			return j + 1, nil
		}
	}
	return 0, fmt.Errorf("iceberg: unterminated JSON string at byte %d", start)
}

func writeJSONString(out *bytes.Buffer, s string) error {
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return err
	}
	out.Truncate(out.Len() - 1) // Encode ends with a newline
	return nil
}
