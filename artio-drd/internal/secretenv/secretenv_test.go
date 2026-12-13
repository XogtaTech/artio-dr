package secretenv

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type mapEnv map[string]string

func (m mapEnv) Lookup(name string) (string, bool) { v, ok := m[name]; return v, ok }
func (m mapEnv) Unset(name string)                 { delete(m, name) }

func secretFile(t *testing.T, value string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte(value), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestStrictModes(t *testing.T) {
	cases := []struct {
		name             string
		env              mapEnv
		require, allow   bool
		strict, wantsErr bool
	}{
		{"default refuses", mapEnv{}, false, false, true, false},
		{"flag opts in", mapEnv{}, false, true, false, false},
		{"env opts in", mapEnv{AllowEnvVar: "1"}, false, false, false, false},
		{"env yes opts in", mapEnv{AllowEnvVar: "yes"}, false, false, false, false},
		{"env 0 stays strict", mapEnv{AllowEnvVar: "0"}, false, false, true, false},
		{"require flag alias", mapEnv{}, true, false, true, false},
		{"require env alias", mapEnv{RequireFilesEnv: "1"}, false, false, true, false},
		{"require=0 does not opt out", mapEnv{RequireFilesEnv: "0"}, false, false, true, false},
		{"require flag beats allow flag", mapEnv{}, true, true, true, false},
		{"require env beats allow env", mapEnv{RequireFilesEnv: "true", AllowEnvVar: "1"}, false, false, true, false},
		{"bad allow value", mapEnv{AllowEnvVar: "maybe"}, false, false, true, true},
		{"bad require value", mapEnv{RequireFilesEnv: "sure"}, false, true, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			strict, err := Strict(c.env, c.require, c.allow)
			if (err != nil) != c.wantsErr {
				t.Fatalf("err = %v, wantsErr %v", err, c.wantsErr)
			}
			if err != nil {
				if !strings.Contains(err.Error(), "is not a boolean") {
					t.Fatalf("error %q does not say the value is not a boolean", err)
				}
				return
			}
			if strict != c.strict {
				t.Fatalf("strict = %v, want %v", strict, c.strict)
			}
		})
	}
}

func TestDefaultRefusesEnvironment(t *testing.T) {
	env := mapEnv{"AWS_SECRET_ACCESS_KEY": "hunter2-value"}
	p := &Policy{Env: env, Strict: true}
	_, err := p.Get("AWS_SECRET_ACCESS_KEY")
	if !errors.Is(err, ErrEnvRefused) {
		t.Fatalf("err = %v, want ErrEnvRefused", err)
	}
	msg := err.Error()
	for _, want := range []string{"AWS_SECRET_ACCESS_KEY ", "AWS_SECRET_ACCESS_KEY_FILE", "-allow-env-secrets", "ARTIO_ALLOW_ENV_SECRETS=1"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q does not name %q", msg, want)
		}
	}
	if strings.Contains(msg, "hunter2") {
		t.Fatal("error carries the value")
	}
	if _, ok := env["AWS_SECRET_ACCESS_KEY"]; ok {
		t.Fatal("a refused variable was left in the environment")
	}
}

func TestOptInAllowsWithOneWarning(t *testing.T) {
	env := mapEnv{"AZURE_CLIENT_SECRET": "s3cr3t-value"}
	var warnings []string
	p := &Policy{Env: env, Strict: false, Warn: func(s string) { warnings = append(warnings, s) }}
	for i := 0; i < 3; i++ {
		v, err := p.Get("AZURE_CLIENT_SECRET")
		if err != nil || v != "s3cr3t-value" {
			t.Fatalf("read %d: %q, %v", i, v, err)
		}
	}
	if len(warnings) != 1 {
		t.Fatalf("%d warnings, want exactly one", len(warnings))
	}
	if !strings.Contains(warnings[0], "AZURE_CLIENT_SECRET_FILE") || strings.Contains(warnings[0], "s3cr3t") {
		t.Fatalf("warning %q", warnings[0])
	}
	if _, ok := env["AZURE_CLIENT_SECRET"]; ok {
		t.Fatal("variable not removed after it was read")
	}
}

func TestFileWinsInEveryMode(t *testing.T) {
	path := secretFile(t, "from-file\n", 0o400)
	for _, strict := range []bool{true, false} {
		warned := false
		p := &Policy{Env: mapEnv{"AZURE_STORAGE_KEY_FILE": path}, Strict: strict, Warn: func(string) { warned = true }}
		v, err := p.Get("AZURE_STORAGE_KEY")
		if err != nil || v != "from-file" {
			t.Fatalf("strict=%v: %q, %v", strict, v, err)
		}
		if warned {
			t.Fatalf("strict=%v: a file-supplied secret was warned about", strict)
		}
	}
}

func TestBothFormsRefused(t *testing.T) {
	path := secretFile(t, "a", 0o600)
	for _, strict := range []bool{true, false} {
		p := &Policy{Env: mapEnv{"X_TOKEN": "b", "X_TOKEN_FILE": path}, Strict: strict}
		if _, err := p.Get("X_TOKEN"); !errors.Is(err, ErrBoth) {
			t.Fatalf("strict=%v: err = %v, want ErrBoth", strict, err)
		}
	}
}

func TestFilePermissionsChecked(t *testing.T) {
	path := secretFile(t, "a", 0o644)
	p := &Policy{Env: mapEnv{"X_TOKEN_FILE": path}, Strict: true}
	if _, err := p.Get("X_TOKEN"); !errors.Is(err, ErrPermissions) {
		t.Fatalf("err = %v, want ErrPermissions", err)
	}
}

func TestSecretName(t *testing.T) {
	for name, want := range map[string]bool{
		"AWS_SECRET_ACCESS_KEY":          true,
		"AWS_SESSION_TOKEN":              true,
		"AZURE_CLIENT_SECRET":            true,
		"POLARIS_CLIENT_SECRET":          true,
		"AZURE_STORAGE_KEY":              true,
		"ARTIO_DR_DB_PASSWORD":           true,
		"VAULT_SECRET_ID":                true,
		"AWS_ACCESS_KEY_ID":              false,
		"AZURE_CLIENT_ID":                false,
		"AWS_REGION":                     false,
		"ARTIO_CLOUD_BUCKET":             false,
		"OAUTH_TOKEN_URL":                false,
		"GOOGLE_APPLICATION_CREDENTIALS": false,
		"AZURE_CLIENT_SECRET_FILE":       false,
	} {
		if got := SecretName(name); got != want {
			t.Errorf("SecretName(%s) = %v, want %v", name, got, want)
		}
	}
}

func TestExpand(t *testing.T) {
	path := secretFile(t, "file-secret\n", 0o400)
	text := "region: ${AWS_REGION}\nid: ${AWS_ACCESS_KEY_ID}\nkey: ${AWS_SECRET_ACCESS_KEY}\n"

	strict := &Policy{Env: mapEnv{"AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID": "AKIDEXAMPLE", "AWS_SECRET_ACCESS_KEY": "env-secret"}, Strict: true}
	_, err := strict.Expand(text)
	if !errors.Is(err, ErrEnvRefused) || !strings.Contains(err.Error(), "AWS_SECRET_ACCESS_KEY_FILE") {
		t.Fatalf("default: err = %v, want a refusal naming AWS_SECRET_ACCESS_KEY_FILE", err)
	}

	fromFile := &Policy{Env: mapEnv{"AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID": "AKIDEXAMPLE", "AWS_SECRET_ACCESS_KEY_FILE": path}, Strict: true}
	out, err := fromFile.Expand(text)
	if err != nil {
		t.Fatal(err)
	}
	if out != "region: eu-west-1\nid: AKIDEXAMPLE\nkey: file-secret\n" {
		t.Fatalf("expanded %q", out)
	}

	warned := 0
	optIn := &Policy{Env: mapEnv{"AWS_REGION": "eu-west-1", "AWS_SECRET_ACCESS_KEY": "env-secret"}, Strict: false, Warn: func(string) { warned++ }}
	out, err = optIn.Expand(text + "again: ${AWS_SECRET_ACCESS_KEY}\n")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "key: env-secret") || !strings.Contains(out, "again: env-secret") || warned != 1 {
		t.Fatalf("opt-in: %q, %d warnings", out, warned)
	}

	// A configuration variable honours NAME_FILE too.
	bucket := secretFile(t, "my-bucket", 0o400)
	out, err = (&Policy{Env: mapEnv{"ARTIO_CLOUD_BUCKET_FILE": bucket}, Strict: true}).Expand("b: ${ARTIO_CLOUD_BUCKET}")
	if err != nil || out != "b: my-bucket" {
		t.Fatalf("config via file: %q, %v", out, err)
	}
}

func TestFlags(t *testing.T) {
	old := Default
	defer func() { Default = old }()

	Default = &Policy{Env: mapEnv{}, Strict: true}
	rest, err := Flags([]string{"cfg.yaml", "--once", "-allow-env-secrets"})
	if err != nil || len(rest) != 2 || rest[0] != "cfg.yaml" || rest[1] != "--once" || Default.Strict {
		t.Fatalf("allow: rest=%v err=%v strict=%v", rest, err, Default.Strict)
	}

	Default = &Policy{Env: mapEnv{}, Strict: true}
	if _, err := Flags([]string{"--allow-env-secrets", "-require-secret-files", "cfg.yaml"}); err != nil || !Default.Strict {
		t.Fatalf("require wins: err=%v strict=%v", err, Default.Strict)
	}

	Default = &Policy{Env: mapEnv{}, Strict: false}
	if _, err := Flags([]string{"cfg.yaml"}); err != nil || !Default.Strict {
		t.Fatalf("no flags: err=%v strict=%v, want strict", err, Default.Strict)
	}

	Default = &Policy{Env: mapEnv{AllowEnvVar: "perhaps"}, Strict: true}
	if _, err := Flags([]string{"cfg.yaml"}); err == nil {
		t.Fatal("an unrecognisable ARTIO_ALLOW_ENV_SECRETS was accepted")
	}
}
