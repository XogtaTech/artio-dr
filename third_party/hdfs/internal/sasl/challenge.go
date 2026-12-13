package sasl

import (
	"errors"
	"fmt"
	"strings"
)

const (
	// QopAuthenication is how the namenode refers to authentication mode, which
	// only establishes mutual authentication without encryption (the default).
	QopAuthentication = "auth"
	// QopIntegrity is how the namenode refers to integrity mode, which, in
	// in addition to authentication, verifies the signature of RPC messages.
	QopIntegrity = "auth-int"
	// QopPrivacy is how the namenode refers to privacy mode, which, in addition
	// to authentication and integrity, provides full end-to-end encryption for
	// RPC messages.
	QopPrivacy = "auth-conf"
)

var qopPriority = map[string]int{
	QopPrivacy:        2,
	QopIntegrity:      1,
	QopAuthentication: 0,
}

type Qops []string

func (q Qops) Len() int { return len(q) }
func (q Qops) Less(i, j int) bool {
	p1, ok := qopPriority[q[i]]
	if !ok {
		p1 = -1
	}

	p2, ok := qopPriority[q[j]]
	if !ok {
		p2 = -1
	}

	return p1 > p2
}
func (q Qops) Swap(i, j int) { q[i], q[j] = q[j], q[i] }

type Challenge struct {
	Realm     string
	Nonce     string
	Qop       Qops
	Charset   string
	Cipher    []string
	Algorithm string
}

func ParseChallenge(challenge []byte) (*Challenge, error) {
	ch := Challenge{}
	s := string(challenge)
	i := 0
	parsedAny := false

	for i < len(s) {
		// Skip leading whitespace and commas.
		for i < len(s) && (s[i] == ',' || s[i] == ' ' || s[i] == '\t' || s[i] == '\r' || s[i] == '\n') {
			i++
		}
		if i >= len(s) {
			break
		}

		// Parse directive key (RFC 2831 token, may contain hyphens).
		keyStart := i
		for i < len(s) && s[i] != '=' && s[i] != ',' {
			i++
		}
		if i >= len(s) || s[i] != '=' {
			return nil, fmt.Errorf("invalid token challenge: %s", challenge)
		}
		key := strings.TrimSpace(s[keyStart:i])
		if key == "" {
			return nil, fmt.Errorf("invalid token challenge: %s", challenge)
		}
		i++ // skip '='

		// Skip optional linear whitespace before value.
		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}

		var val string
		if i < len(s) && s[i] == '"' {
			i++ // skip opening quote
			var b strings.Builder
			closed := false
			for i < len(s) {
				if s[i] == '\\' && i+1 < len(s) {
					b.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == '"' {
					i++ // skip closing quote
					closed = true
					break
				}
				b.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("invalid token challenge: unterminated quote in %s", challenge)
			}
			val = b.String()
		} else {
			valStart := i
			for i < len(s) && s[i] != ',' {
				i++
			}
			val = strings.TrimSpace(s[valStart:i])
		}

		parsedAny = true
		switch key {
		case "realm":
			ch.Realm = val
		case "nonce":
			ch.Nonce = val
		case "qop":
			ch.Qop = splitCSV(val)
		case "charset":
			ch.Charset = val
		case "cipher":
			ch.Cipher = splitCSV(val)
		case "algorithm":
			ch.Algorithm = val
		default:
		}
	}

	if !parsedAny {
		return nil, fmt.Errorf("invalid token challenge: %s", challenge)
	}

	if len(ch.Qop) == 0 {
		return nil, errors.New("invalid token challenge: no selected QOP")
	}

	if ch.Nonce == "" {
		return nil, errors.New("invalid token challenge: missing nonce")
	}

	return &ch, nil
}

func splitCSV(val string) []string {
	parts := strings.Split(val, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
