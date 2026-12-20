// Package secretenv reads a secret from a file named by NAME_FILE, and refuses
// to read it from the environment variable NAME unless the operator opts in.
//
// The file is the supported form. An environment variable is readable by
// anything that can read the process environment — /proc/<pid>/environ for the
// same user or root, `docker inspect`, `kubectl describe`, a crash reporter, a
// child process that inherits it — and it outlives the moment it was needed. A
// file can be owned by the service user, mode 0400, and mounted from a secrets
// store: Docker and Kubernetes secrets and systemd's LoadCredential= all
// produce exactly that. So a file is refused when its group or other
// permission bits are set.
//
// A secret supplied only as NAME is a startup error that names NAME, asks for
// NAME_FILE and names the opt-in: -allow-env-secrets, or
// ARTIO_ALLOW_ENV_SECRETS=1. With the opt-in the variable is still accepted,
// and a warning is printed once per variable. -require-secret-files and
// ARTIO_REQUIRE_SECRET_FILES are the same switches Artio Keyring and Artio
// Custody take; here they are aliases of the default, and when one of them is
// set together with the opt-in the stricter wins.
//
// Either way a variable that was read is removed from this process's
// environment, so nothing started later inherits it. Unsetting cannot scrub
// the copy the kernel placed on the stack at exec — /proc/<pid>/environ still
// shows it — which is why the file is the rule and the variable the exception.
//
// What this cannot reach: a variable read by something other than Artio's own
// code — a JVM, the Hadoop client, a cloud CLI started beside the daemon. Those
// read their own variables, and nothing here sees them.
package secretenv

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

// FileSuffix is appended to a variable's name to name the file that holds it.
const FileSuffix = "_FILE"

// MaxFileBytes bounds a secret file. A key or a token is tens of bytes, a
// service-account key a few kilobytes; much more is the wrong file.
const MaxFileBytes = 64 << 10

// The opt-in, and the strict switches kept as aliases of the default. The
// names are the ones Artio Keyring and Artio Custody take.
const (
	AllowEnvVar      = "ARTIO_ALLOW_ENV_SECRETS"
	AllowFlag        = "allow-env-secrets"
	RequireFilesEnv  = "ARTIO_REQUIRE_SECRET_FILES"
	RequireFilesFlag = "require-secret-files"
)

// ErrBoth means a secret was given twice, once in the environment and once as
// a file. Refused rather than resolved by precedence: the two disagreeing is a
// misconfiguration, and picking one silently is how the wrong key gets used.
var ErrBoth = errors.New("secretenv: set either the variable or its _FILE form, not both")

// ErrPermissions means a secret file is readable or writable by group or other.
var ErrPermissions = errors.New("secretenv: secret file is accessible to group or other")

// ErrEnvRefused means a secret was supplied as a plain environment variable
// without the opt-in.
var ErrEnvRefused = errors.New("secretenv: secrets are read from files by default")

// Env is where variables are read from and removed from. OS is the process
// environment; tests supply their own.
type Env interface {
	Lookup(name string) (string, bool)
	Unset(name string)
}

type osEnv struct{}

func (osEnv) Lookup(name string) (string, bool) { return os.LookupEnv(name) }
func (osEnv) Unset(name string)                 { _ = os.Unsetenv(name) }

// OS is the process environment.
var OS Env = osEnv{}

// parseBool reads a switch: unset or empty is not set; 1/t/true/yes/on and
// 0/f/false/no/off are what they say; anything else is an error rather than a
// silent guess.
func parseBool(env Env, name string) (set, value bool, err error) {
	v, ok := env.Lookup(name)
	v = strings.TrimSpace(v)
	if !ok || v == "" {
		return false, false, nil
	}
	switch strings.ToLower(v) {
	case "yes", "on":
		return true, true, nil
	case "no", "off":
		return true, false, nil
	}
	b, perr := strconv.ParseBool(v)
	if perr != nil {
		return false, false, fmt.Errorf("%s=%q is not a boolean; use 1 or 0", name, v)
	}
	return true, b, nil
}

// Strict resolves the mode from the two flags and their variables: strict
// unless the operator opted in to environment secrets, and strict whenever
// -require-secret-files or ARTIO_REQUIRE_SECRET_FILES asks for it, opt-in or
// not. ARTIO_REQUIRE_SECRET_FILES=0 does not opt out; only the opt-in does.
func Strict(env Env, requireFlag, allowFlag bool) (bool, error) {
	_, requireEnv, err := parseBool(env, RequireFilesEnv)
	if err != nil {
		return true, err
	}
	_, allowEnv, err := parseBool(env, AllowEnvVar)
	if err != nil {
		return true, err
	}
	if requireFlag || requireEnv {
		return true, nil
	}
	return !(allowFlag || allowEnv), nil
}

// Source says where a secret came from.
type Source string

const (
	Unset Source = ""
	File  Source = "file"
	Var   Source = "env"
)

// RefusedError is the message for a secret refused from the environment. It
// names the variable, its file form and the opt-in, never the value.
func RefusedError(name string) error {
	return fmt.Errorf("%w: %s is set in the environment, and secrets are read from files by "+
		"default: put it in a file owned by the service user (mode 0400) and set %s%s to its "+
		"path, or opt in to environment secrets with -%s (or %s=1)",
		ErrEnvRefused, name, name, FileSuffix, AllowFlag, AllowEnvVar)
}

// EnvWarning is the warning for a secret read from the variable name under the
// opt-in. It names the variable, never the value.
func EnvWarning(name string) string {
	return fmt.Sprintf("%s was read from the environment, where anything that can read this "+
		"process's environment can read it too; it was accepted only because -%s or %s is set. "+
		"Set %s%s naming an owner-only file instead",
		name, AllowFlag, AllowEnvVar, name, FileSuffix)
}

// Load returns the secret called name: the contents of the file named by
// name+FileSuffix, or else — only when strict is false — the value of name.
// Surrounding whitespace is trimmed. An unset secret returns nil, Unset and no
// error; the caller decides whether that is fatal. A variable that was looked
// at is removed from env whether it was accepted or refused.
func Load(env Env, name string, strict bool) ([]byte, Source, error) {
	path, fromFile := env.Lookup(name + FileSuffix)
	val, fromVar := env.Lookup(name)
	fromFile = fromFile && path != ""
	fromVar = fromVar && val != ""
	switch {
	case fromFile && fromVar:
		env.Unset(name)
		return nil, Unset, fmt.Errorf("%w: %s and %s%s", ErrBoth, name, name, FileSuffix)
	case fromFile:
		b, err := ReadFile(path)
		if err != nil {
			return nil, Unset, fmt.Errorf("%s%s: %w", name, FileSuffix, err)
		}
		return b, File, nil
	case fromVar:
		env.Unset(name)
		if strict {
			return nil, Unset, RefusedError(name)
		}
		return bytes.TrimSpace([]byte(val)), Var, nil
	}
	return nil, Unset, nil
}

// Policy is the process's resolved mode and what it has read. The daemon
// configures Default once at startup; the code that needs a secret calls Get.
type Policy struct {
	Env    Env
	Strict bool
	// Warn receives the opt-in warning, once per variable. Nil discards it.
	Warn func(string)

	mu     sync.Mutex
	values map[string]string
	warned map[string]bool
}

// Default is the process policy: strict, reading the process environment,
// warning on stderr, until Configure says otherwise.
var Default = &Policy{Env: OS, Strict: true, Warn: func(s string) {
	fmt.Fprintln(os.Stderr, "artio-drd: warning:", s)
}}

// Configure sets the process policy's mode.
func Configure(strict bool) {
	Default.mu.Lock()
	Default.Strict = strict
	Default.values = nil
	Default.mu.Unlock()
}

// Get returns the secret name through Default.
func Get(name string) (string, error) { return Default.Get(name) }

// Get returns the secret name: from NAME_FILE, or from NAME when the policy
// allows it. "" with no error means neither is set. A value is remembered, so a
// second read after the variable was removed from the environment returns the
// same value instead of nothing.
func (p *Policy) Get(name string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if v, ok := p.values[name]; ok {
		return v, nil
	}
	b, src, err := Load(p.Env, name, p.Strict)
	if err != nil {
		return "", err
	}
	v := string(b)
	clear(b)
	if src == Var && p.Warn != nil && !p.warned[name] {
		if p.warned == nil {
			p.warned = map[string]bool{}
		}
		p.warned[name] = true
		p.Warn(EnvWarning(name))
	}
	if p.values == nil {
		p.values = map[string]string{}
	}
	p.values[name] = v
	return v, nil
}

// secretName matches a variable name that holds a credential rather than
// configuration: a password, a secret, a token, a credential, a key — but not
// a key's identifier (AWS_ACCESS_KEY_ID), a URL (OAUTH_TOKEN_URL) or a path to
// a key file (GOOGLE_APPLICATION_CREDENTIALS_PATH, NAME_FILE).
var secretName = regexp.MustCompile(`(PASSWORD|PASSWD|SECRET|TOKEN|CREDENTIAL|_KEY$|^KEY$|ACCOUNT_KEY|PRIVATE_KEY|DIGEST_AUTH)`)

// SecretName reports whether a variable named name is treated as a secret when
// it is expanded into a configuration file.
func SecretName(name string) bool {
	n := strings.ToUpper(name)
	if n == "GOOGLE_APPLICATION_CREDENTIALS" || n == "AWS_SHARED_CREDENTIALS_FILE" {
		// Paths to a credential file, named by convention, not credentials.
		return false
	}
	for _, notSecret := range []string{FileSuffix, "_PATH", "_DIR", "_URL", "_URI",
		"_ENDPOINT", "_KEY_ID", "_CLIENT_ID", "_ARN", "_NAME"} {
		if strings.HasSuffix(n, notSecret) {
			return false
		}
	}
	return secretName.MatchString(n)
}

// Expand replaces ${NAME} and $NAME in text, as os.ExpandEnv does, through the
// policy: every NAME honours NAME_FILE, and a NAME that SecretName says holds a
// credential is read with Get — refused from the environment unless the
// policy allows it. Any other NAME is configuration and expands from the
// environment as before. The first error stops the expansion.
func (p *Policy) Expand(text string) (string, error) {
	var first error
	out := os.Expand(text, func(name string) string {
		if first != nil {
			return ""
		}
		if SecretName(name) {
			v, err := p.Get(name)
			if err != nil {
				first = fmt.Errorf("${%s}: %w", name, err)
			}
			return v
		}
		if path, ok := p.Env.Lookup(name + FileSuffix); ok && path != "" {
			if v, set := p.Env.Lookup(name); set && v != "" {
				first = fmt.Errorf("${%s}: %w: %s and %s%s", name, ErrBoth, name, name, FileSuffix)
				return ""
			}
			b, err := ReadFile(path)
			if err != nil {
				first = fmt.Errorf("${%s}: %s%s: %w", name, name, FileSuffix, err)
				return ""
			}
			return string(b)
		}
		v, _ := p.Env.Lookup(name)
		return v
	})
	if first != nil {
		return "", first
	}
	return out, nil
}

// Expand expands text through Default.
func Expand(text string) (string, error) { return Default.Expand(text) }

// Flags takes the secret switches out of args, wherever they stand —
// -allow-env-secrets and -require-secret-files, with one dash or two, bare or
// =true/=false — configures Default from them and the environment, and
// returns the remaining arguments.
func Flags(args []string) ([]string, error) {
	var allow, require bool
	rest := make([]string, 0, len(args))
	for _, a := range args {
		name, value, hasValue := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if !strings.HasPrefix(a, "-") || (name != AllowFlag && name != RequireFilesFlag) {
			rest = append(rest, a)
			continue
		}
		on := true
		if hasValue {
			b, err := strconv.ParseBool(value)
			if err != nil {
				return nil, fmt.Errorf("-%s=%q is not a boolean", name, value)
			}
			on = b
		}
		if name == AllowFlag {
			allow = on
		} else {
			require = on
		}
	}
	strict, err := Strict(Default.Env, require, allow)
	if err != nil {
		return nil, err
	}
	Configure(strict)
	return rest, nil
}

// ReadFile reads a secret file, refusing one that is not a regular file or
// whose permissions let anyone but its owner read or write it. Symbolic links
// are followed, because that is how Kubernetes mounts a secret; the mode
// checked is the target's.
func ReadFile(path string) ([]byte, error) {
	f, err := os.Open(path) // #nosec G304 -- the path is operator configuration (CLI argument, config file or environment), read with the daemon's own permissions
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("secretenv: %s is not a regular file", path)
	}
	if perm := fi.Mode().Perm(); perm&0o077 != 0 && runtime.GOOS != "windows" {
		return nil, fmt.Errorf("%w: %s is mode %04o; make it 0400 or 0600 and owned by "+
			"the service user (Kubernetes: defaultMode 0400; Docker Compose secrets: "+
			"mode 0400; systemd LoadCredential= already does this)", ErrPermissions, path, perm)
	}
	if fi.Size() > MaxFileBytes {
		return nil, fmt.Errorf("secretenv: %s is %d bytes, more than a secret should be", path, fi.Size())
	}
	b, err := io.ReadAll(io.LimitReader(f, MaxFileBytes+1))
	if err != nil {
		clear(b)
		return nil, err
	}
	if len(b) > MaxFileBytes {
		clear(b)
		return nil, fmt.Errorf("secretenv: %s grew past %d bytes", path, MaxFileBytes)
	}
	trimmed := append([]byte(nil), bytes.TrimSpace(b)...)
	clear(b)
	return trimmed, nil
}
