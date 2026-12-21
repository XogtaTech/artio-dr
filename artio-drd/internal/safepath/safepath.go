// Package safepath treats a path as a list of segments and refuses every
// spelling that could step outside the place it is meant to name.
//
// A path reaches the daemon from the primary — an inotify event, an edit-log
// record, a metastore location — and becomes a path or key on the DR side by
// being appended to a configured root. Lexical cleaning (path.Join,
// filepath.Clean, URI normalisation) is the wrong tool for that: it resolves
// "/warehouse/../../etc/passwd" to "/etc/passwd" instead of refusing it, and
// "/" joined onto a root is the root itself. So nothing here cleans. A path is
// split on "/", and any segment that is empty, ".", "..", carries a
// separator, or decodes (once) to one of those, is an error naming the path.
// A segment that still holds a percent-escape after one decode is refused as
// double-encoded: whichever layer decodes it next would see something else.
package safepath

import (
	"errors"
	"fmt"
	"strings"
)

// Error is the refusal: the path as given and what is wrong with it.
type Error struct {
	Path   string
	Reason string
}

func (e *Error) Error() string {
	return fmt.Sprintf("unsafe path %q: %s", e.Path, e.Reason)
}

// Segments splits an absolute slash path into its segments and checks each.
// "/" is zero segments. With allowTrailingSlash, one trailing "/" is accepted
// (a metastore location may carry one); otherwise it is an empty segment.
func Segments(p string, allowTrailingSlash bool) ([]string, error) {
	if p == "" {
		return nil, &Error{Path: p, Reason: "empty path"}
	}
	if !strings.HasPrefix(p, "/") {
		return nil, &Error{Path: p, Reason: "not an absolute path"}
	}
	if p == "/" {
		return nil, nil
	}
	body := p[1:]
	if allowTrailingSlash {
		body = strings.TrimSuffix(body, "/")
	}
	parts := strings.Split(body, "/")
	for _, part := range parts {
		if err := CheckSegment(part); err != nil {
			return nil, &Error{Path: p, Reason: err.(*Error).Reason}
		}
	}
	return parts, nil
}

// CheckSegment refuses one path segment that is empty, a dot segment, carries
// a separator or a control character, or does so once percent-decoded, or is
// still percent-encoded after one decode.
func CheckSegment(segment string) error {
	if reason := segmentProblem(segment); reason != "" {
		return &Error{Path: segment, Reason: reason}
	}
	decoded, changed := decodeOnce(segment)
	if !changed {
		return nil
	}
	if reason := segmentProblem(decoded); reason != "" {
		return &Error{Path: segment, Reason: "percent-encoded " + reason}
	}
	if _, again := decodeOnce(decoded); again {
		return &Error{Path: segment, Reason: "double percent-encoding"}
	}
	return nil
}

func segmentProblem(segment string) string {
	switch segment {
	case "":
		return "empty segment"
	case ".", "..":
		return "dot segment " + segment
	}
	for _, r := range segment {
		switch {
		case r == '/':
			return "separator inside a segment"
		case r == '\\':
			// Azure Blob turns "\" into "/" and Windows tools treat it as a
			// separator; HDFS never needs one in a replicated path.
			return "backslash in a segment"
		case r < 0x20 || r == 0x7f:
			return "control character in a segment"
		}
	}
	return ""
}

// decodeOnce decodes every well-formed %XX escape and leaves anything else as
// it is. It reports whether anything was decoded.
func decodeOnce(s string) (string, bool) {
	if !strings.Contains(s, "%") {
		return s, false
	}
	var out strings.Builder
	changed := false
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) && isHex(s[i+1]) && isHex(s[i+2]) {
			out.WriteByte(unhex(s[i+1])<<4 | unhex(s[i+2]))
			i += 2
			changed = true
			continue
		}
		out.WriteByte(s[i])
	}
	return out.String(), changed
}

func isHex(c byte) bool {
	return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') || ('A' <= c && c <= 'F')
}

func unhex(c byte) byte {
	switch {
	case '0' <= c && c <= '9':
		return c - '0'
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10
	default:
		return c - 'A' + 10
	}
}

// Join renders segments under an already-checked root ("/" or "/a/b") with
// one "/" between each, without any cleaning.
func Join(root string, segments []string) string {
	root = strings.TrimSuffix(root, "/")
	if len(segments) == 0 {
		if root == "" {
			return "/"
		}
		return root
	}
	return root + "/" + strings.Join(segments, "/")
}

// SplitQualified splits "scheme://authority/path" into its parts. An
// unqualified path comes back with empty scheme and authority. The path part
// of "scheme://authority" alone is "/".
func SplitQualified(p string) (scheme, authority, rest string, qualified bool) {
	idx := strings.Index(p, "://")
	if idx <= 0 || strings.ContainsAny(p[:idx], "/\\") {
		return "", "", p, false
	}
	scheme = p[:idx]
	after := p[idx+3:]
	slash := strings.IndexByte(after, '/')
	if slash < 0 {
		return scheme, after, "/", true
	}
	return scheme, after[:slash], after[slash:], true
}

// Relabel reports a refusal against the path as it was given, not the part of
// it that was being checked.
func Relabel(err error, p string) error {
	var refusal *Error
	if errors.As(err, &refusal) {
		return &Error{Path: p, Reason: refusal.Reason}
	}
	return err
}

// PathPart returns the path of a configured prefix in any of the forms Hadoop
// writes one: "scheme://authority/path", "scheme:/path" (file:/tmp/x), or a
// bare "/path". ok is false for anything else.
func PathPart(prefix string) (string, bool) {
	if _, _, rest, qualified := SplitQualified(prefix); qualified {
		return rest, true
	}
	if strings.HasPrefix(prefix, "/") {
		return prefix, true
	}
	if colon := strings.IndexByte(prefix, ':'); colon > 0 && validScheme(prefix[:colon]) &&
		strings.HasPrefix(prefix[colon+1:], "/") {
		return prefix[colon+1:], true
	}
	return "", false
}

func validScheme(scheme string) bool {
	for i := 0; i < len(scheme); i++ {
		c := scheme[i]
		alpha := ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z')
		if !alpha && (i == 0 || !(('0' <= c && c <= '9') || c == '+' || c == '-' || c == '.')) {
			return false
		}
	}
	return scheme != ""
}
