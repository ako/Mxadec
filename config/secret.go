package config

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
)

// ValidSecretRef reports whether ref names a secret rather than holding
// one: env:NAME, or file:PATH for a file only its owner can read.
func ValidSecretRef(ref string) bool {
	return strings.HasPrefix(ref, "env:") && len(ref) > 4 || strings.HasPrefix(ref, "file:") && len(ref) > 5
}

// ResolveSecret reads the secret ref names. A file is read fresh each
// time, so a rotated token is picked up without a restart; it must not be
// readable by others.
func ResolveSecret(ref string) (string, error) {
	switch {
	case strings.HasPrefix(ref, "env:"):
		name := ref[4:]
		v := os.Getenv(name)
		if v == "" {
			return "", fmt.Errorf("environment variable %s is empty", name)
		}
		return v, nil
	case strings.HasPrefix(ref, "file:"):
		p := (&Config{}).Abs(ref[5:])
		st, err := os.Stat(p)
		if err != nil {
			return "", err
		}
		if runtime.GOOS != "windows" && st.Mode().Perm()&0o077 != 0 {
			return "", fmt.Errorf("%s is readable by others (mode %v); chmod 600 it", p, st.Mode().Perm())
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return "", err
		}
		v := strings.TrimSpace(string(b))
		if v == "" {
			return "", fmt.Errorf("%s is empty", p)
		}
		return v, nil
	}
	return "", errors.New("a secret must be referenced as env:NAME or file:PATH")
}
