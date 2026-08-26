package hmsstream

import (
	"errors"
	"net/url"
	"regexp"
	"sort"
	"strings"
)

type LocationMode string

const (
	LocationPrefix   LocationMode = "PREFIX"
	LocationRelative LocationMode = "RELATIVE"
)

var hdfsAuthorityPattern = regexp.MustCompile(`(?i)hdfs://[^/\\"'\s]+`)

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

	StripAuthorities []string
}

// sourcePrefixes lists every spelling to rewrite, longest first so a prefix
// that contains another cannot shadow it.
func (rewrite LocationRewrite) sourcePrefixes() []string {
	prefixes := make([]string, 0, len(rewrite.SourceAliases)+1)
	if rewrite.SourcePrefix != "" {
		prefixes = append(prefixes, rewrite.SourcePrefix)
	}
	for _, alias := range rewrite.SourceAliases {
		if alias = strings.TrimSpace(alias); alias != "" {
			prefixes = append(prefixes, alias)
		}
	}
	sort.SliceStable(prefixes, func(i, j int) bool {
		return len(prefixes[i]) > len(prefixes[j])
	})
	return prefixes
}

func NewLocationRewrite(mode, sourcePrefix, targetPrefix string, stripAuthorities []string,
	sourceAliases ...string) (LocationRewrite, error) {
	normalizedMode := LocationMode(strings.ToUpper(strings.TrimSpace(mode)))
	if normalizedMode == "" {
		normalizedMode = LocationPrefix
	}
	switch normalizedMode {
	case LocationPrefix:
		if sourcePrefix == "" || targetPrefix == "" {
			return LocationRewrite{}, errors.New("PREFIX location rewriting requires sourcePrefix and targetPrefix")
		}
	case LocationRelative:
	default:
		return LocationRewrite{}, errors.New("locationMode must be PREFIX or RELATIVE")
	}
	return LocationRewrite{
		Mode:             normalizedMode,
		SourcePrefix:     sourcePrefix,
		SourceAliases:    append([]string(nil), sourceAliases...),
		TargetPrefix:     targetPrefix,
		StripAuthorities: append([]string(nil), stripAuthorities...),
	}, nil
}

func (rewrite LocationRewrite) RewriteLocation(location string) string {
	if rewrite.Mode == LocationPrefix {
		for _, prefix := range rewrite.sourcePrefixes() {
			if strings.HasPrefix(location, prefix) {
				return rewrite.TargetPrefix + strings.TrimPrefix(location, prefix)
			}
		}
		return location
	}
	parsed, err := url.Parse(location)
	if err != nil || !strings.EqualFold(parsed.Scheme, "hdfs") || !rewrite.authorityAllowed(parsed.Host) {
		return location
	}
	if parsed.Path == "" {
		return "/"
	}
	return parsed.Path
}

func (rewrite LocationRewrite) RewriteBody(body string) string {
	if rewrite.Mode == LocationPrefix {
		for _, prefix := range rewrite.sourcePrefixes() {
			body = strings.ReplaceAll(body, prefix, rewrite.TargetPrefix)
		}
		return body
	}
	return hdfsAuthorityPattern.ReplaceAllStringFunc(body, func(token string) string {
		authority := token[len("hdfs://"):]
		if rewrite.authorityAllowed(authority) {
			return ""
		}
		return token
	})
}

func (rewrite LocationRewrite) authorityAllowed(authority string) bool {
	if len(rewrite.StripAuthorities) == 0 {
		return true
	}
	host := authority
	if parsed, err := url.Parse("hdfs://" + authority); err == nil && parsed.Hostname() != "" {
		host = parsed.Hostname()
	}
	for _, allowed := range rewrite.StripAuthorities {
		allowed = strings.TrimSpace(allowed)
		if strings.EqualFold(authority, allowed) || strings.EqualFold(host, allowed) {
			return true
		}
	}
	return false
}
