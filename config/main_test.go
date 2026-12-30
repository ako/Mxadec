package config

import (
	"os"
	"path/filepath"
	"testing"
)

// TestMain keeps the developer's own user config out of the tests, and
// stops hooks from starting background ships of the test binary.
func TestMain(m *testing.M) {
	dir, _ := os.MkdirTemp("", "adc-test")
	os.Setenv("ADC_USER_CONFIG", filepath.Join(dir, "no-user-config.toml"))
	os.Setenv("ADC_NO_BACKGROUND", "1")
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}
