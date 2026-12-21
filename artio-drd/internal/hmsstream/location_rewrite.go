package hmsstream

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/safepath"
)

type LocationMode string

const (
	LocationPrefix   LocationMode = "PREFIX"
	LocationRelative LocationMode = "RELATIVE"
)

// LocationRewrite maps the primary's locations onto DR.
//
// A location is rewritten only when its scheme and authority are exactly a
// configured one and the match ends at a segment boundary: with a source of
// "hdfs://nn:8020/warehouse", "hdfs://nn:8020/warehouse-evil/t" is a different
// directory and is left alone, never turned into ".../mirror-evil/t". The path
// after the match is checked segment by segment (safepath) and never cleaned:
// a "..", ".", empty segment, percent-encoded traversal, double encoding or a
// JSON escape inside it makes the rewrite an error, so a location cannot be
// steered outside the target prefix by the text that follows it.
type LocationRewrite struct {
	Mode LocationMode
	// SourcePrefix is the primary's canonical prefix, and SourceAliases are
	// the other spellings the same cluster answers to. A cluster is routinely
	// known by both an HA nameservice and a host:port, and the metastore
	// stores whichever the client used, so one prefix leaves the rest
	// untouched — and an untouched location on the DR side still names the
	// primary.
	SourcePrefix  string
	SourceAliases []string
	TargetPrefix  string

	// StripAuthorities are the authorities RELATIVE mode removes, compared as
	// whole strings (case-insensitively, as host names are): "nn" does not
	// cover "nn:8020", and "user@nn:8020" is not "nn:8020". Required in
	// RELATIVE mode — an empty list would strip a foreign cluster's
	// authority and make its location look local.
	StripAuthorities []string
}

// sourcePrefixes lists every spelling to rewrite, longest first so a prefix
// that contains another cannot shadow it.
func (rewrite LocationRewrite) sourcePrefixes() []string {
	prefixes := make([]string, 0, len(rewrite.SourceAliases)+1)
	if rewrite.SourcePrefix != "" {
		prefixes = append(prefixes, trimPrefix(rewrite.SourcePrefix))
	}
	for _, alias := range rewrite.SourceAliases {
		if alias = strings.TrimSpace(alias); alias != "" {
			prefixes = append(prefixes, trimPrefix(alias))
		}
	}
	sort.SliceStable(prefixes, func(i, j int) bool {
		return len(prefixes[i]) > len(prefixes[j])
	})
	return prefixes
}

// trimPrefix drops a trailing "/" so every prefix ends where a segment does.
func trimPrefix(prefix string) string {
	if trimmed := strings.TrimRight(prefix, "/"); trimmed != "" && !strings.HasSuffix(trimmed, ":") {
		return trimmed
	}
	return prefix
}

func NewLocationRewrite(mode, sourcePrefix, targetPrefix string, stripAuthorities []string,
	sourceAliases ...string) (LocationRewrite, error) {
	normalizedMode := LocationMode(strings.ToUpper(strings.TrimSpace(mode)))
	if normalizedMode == "" {
		normalizedMode = LocationPrefix
	}
	var strip []string
	switch normalizedMode {
	case LocationPrefix:
		if sourcePrefix == "" || targetPrefix == "" {
			return LocationRewrite{}, errors.New("PREFIX location rewriting requires sourcePrefix and targetPrefix")
		}
		for _, prefix := range append([]string{sourcePrefix, targetPrefix}, sourceAliases...) {
			if strings.TrimSpace(prefix) == "" {
				continue
			}
			if err := checkPrefix(prefix); err != nil {
				return LocationRewrite{}, err
			}
		}
	case LocationRelative:
		for _, authority := range stripAuthorities {
			if authority = strings.TrimSpace(authority); authority != "" {
				strip = append(strip, authority)
			}
		}
		if len(strip) == 0 {
			return LocationRewrite{}, errors.New("RELATIVE location rewriting requires stripAuthorities: " +
				"the primary's authorities, each exactly as locations spell it (host:port and nameservice); " +
				"an empty list would strip any cluster's authority")
		}
	default:
		return LocationRewrite{}, errors.New("locationMode must be PREFIX or RELATIVE")
	}
	return LocationRewrite{
		Mode:             normalizedMode,
		SourcePrefix:     sourcePrefix,
		SourceAliases:    append([]string(nil), sourceAliases...),
		TargetPrefix:     targetPrefix,
		StripAuthorities: strip,
	}, nil
}

// checkPrefix refuses a configured prefix whose path part is not a clean
// segment list — Artio's own setting, so it is reported, not cleaned.
func checkPrefix(prefix string) error {
	rest, ok := safepath.PathPart(prefix)
	if !ok {
		return fmt.Errorf("location prefix %q is not scheme://authority[/path], scheme:/path or an absolute path", prefix)
	}
	if _, err := safepath.Segments(rest, true); err != nil {
		return fmt.Errorf("location prefix: %w", safepath.Relabel(err, prefix))
	}
	return nil
}

// RewriteLocation maps one location. A location this rewrite does not own is
// returned unchanged; one it owns whose path is unsafe is an error.
func (rewrite LocationRewrite) RewriteLocation(location string) (string, error) {
	if rewrite.Mode == LocationPrefix {
		for _, prefix := range rewrite.sourcePrefixes() {
			if location == prefix {
				return trimPrefix(rewrite.TargetPrefix), nil
			}
			if strings.HasPrefix(location, prefix+"/") {
				rest := location[len(prefix):]
				if err := checkLocationPath(rest, location); err != nil {
					return "", err
				}
				return trimPrefix(rewrite.TargetPrefix) + rest, nil
			}
		}
		return location, nil
	}
	scheme, authority, rest, qualified := safepath.SplitQualified(location)
	if !qualified || !strings.EqualFold(scheme, "hdfs") || !rewrite.authorityListed(authority) {
		return location, nil
	}
	if err := checkLocationPath(rest, location); err != nil {
		return "", err
	}
	return rest, nil
}

// RewriteBody rewrites every location in a raw notification body the way
// RewriteLocation rewrites one. Any owned location with an unsafe path makes
// the whole body an error: a partial rewrite would replay the rest.
func (rewrite LocationRewrite) RewriteBody(body string) (string, error) {
	var out strings.Builder
	out.Grow(len(body))
	prefixes := rewrite.sourcePrefixes()
	target := trimPrefix(rewrite.TargetPrefix)
	for i := 0; i < len(body); {
		if i > 0 && !startsLocation(body[i-1]) {
			out.WriteByte(body[i])
			i++
			continue
		}
		consumed, replacement, err := rewrite.matchAt(body, i, prefixes, target)
		if err != nil {
			return "", err
		}
		if consumed == 0 {
			out.WriteByte(body[i])
			i++
			continue
		}
		out.WriteString(replacement)
		i += consumed
	}
	return out.String(), nil
}

// matchAt reports how many bytes of body, from i, are an owned location, and
// what they become. Zero means no owned location starts at i.
func (rewrite LocationRewrite) matchAt(body string, i int, prefixes []string, target string) (int, string, error) {
	if rewrite.Mode == LocationPrefix {
		for _, prefix := range prefixes {
			if !strings.HasPrefix(body[i:], prefix) {
				continue
			}
			start := i + len(prefix)
			end, err := locationEnd(body, start)
			if err != nil {
				return 0, "", err
			}
			rest := body[start:end]
			if rest != "" && rest[0] != '/' {
				continue // not at a segment boundary: a different directory
			}
			if err := checkLocationPath(rest, body[i:end]); err != nil {
				return 0, "", err
			}
			return end - i, target + rest, nil
		}
		return 0, "", nil
	}
	const scheme = "hdfs://"
	if len(body)-i < len(scheme) || !strings.EqualFold(body[i:i+len(scheme)], scheme) {
		return 0, "", nil
	}
	authorityStart := i + len(scheme)
	authorityEnd := authorityStart
	for authorityEnd < len(body) && !isAuthorityEnd(body[authorityEnd]) {
		authorityEnd++
	}
	if !rewrite.authorityListed(body[authorityStart:authorityEnd]) {
		return 0, "", nil
	}
	end, err := locationEnd(body, authorityEnd)
	if err != nil {
		return 0, "", err
	}
	rest := body[authorityEnd:end]
	if rest == "" {
		return end - i, "/", nil
	}
	if rest[0] != '/' {
		return 0, "", nil
	}
	if err := checkLocationPath(rest, body[i:end]); err != nil {
		return 0, "", err
	}
	return end - i, rest, nil
}

// locationEnd finds where a location that continues at start ends: the
// closing quote of its JSON string — a bare `"`, or the escaped `\"` of a JSON
// document nested inside a string — or the end of the body. Locations carry
// spaces and quotes-free text, so nothing else ends one. Any other escape
// (`\/`, `.`, `\\`) would be decoded into the path by the replayer after
// it has been checked here, so it is refused instead.
func locationEnd(body string, start int) (int, error) {
	for j := start; j < len(body); j++ {
		switch c := body[j]; {
		case c == '"':
			return j, nil
		case c == '\\':
			k := j
			for k < len(body) && body[k] == '\\' {
				k++
			}
			if k < len(body) && body[k] == '"' {
				return j, nil
			}
			return 0, &safepath.Error{Path: body[start:min(len(body), k+1)],
				Reason: "escaped character in a location"}
		case c < 0x20 || c == 0x7f:
			return j, nil
		}
	}
	return len(body), nil
}

// checkLocationPath checks the path that follows an owned prefix or
// authority: empty (the prefix itself), or "/" and clean segments, with one
// trailing "/" allowed as metastore locations sometimes carry one.
func checkLocationPath(rest, location string) error {
	if rest == "" {
		return nil
	}
	if _, err := safepath.Segments(rest, true); err != nil {
		return fmt.Errorf("refusing to rewrite metastore location: %w", safepath.Relabel(err, location))
	}
	return nil
}

// startsLocation reports whether a location may begin after this byte: the
// start of a JSON string (or of a nested one, after its escaped quote), or
// a separator. Never inside another token — "xhdfs://…" or the "hdfs://…"
// embedded in "s3a://bucket/hdfs://…" is not a location of this cluster.
func startsLocation(c byte) bool {
	switch c {
	case '"', '\'', ' ', '\t', '\n', '\r', '=', ',', '(', '[', '{', ':':
		return true
	}
	return false
}

func isAuthorityEnd(c byte) bool {
	return c == '/' || c == '"' || c == '\\' || c == '\'' || c <= ' ' || c == 0x7f
}

// authorityListed compares a location's whole authority with each configured
// one. No host-only fallback: "nn" does not cover "nn:9999".
func (rewrite LocationRewrite) authorityListed(authority string) bool {
	for _, allowed := range rewrite.StripAuthorities {
		if strings.EqualFold(authority, strings.TrimSpace(allowed)) {
			return true
		}
	}
	return false
}
