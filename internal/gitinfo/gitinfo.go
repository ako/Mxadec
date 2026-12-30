// Package gitinfo asks git about the repository a directory belongs to.
// Every function returns "" when dir is not in a git repository or git is
// not installed.
package gitinfo

import (
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

func run(dir string, args ...string) string {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func abs(dir, p string) string {
	if p == "" {
		return ""
	}
	if !filepath.IsAbs(p) {
		p = filepath.Join(dir, p)
	}
	return filepath.Clean(p)
}

// CommonDir is the git directory shared by all worktrees of a clone,
// e.g. /repo/.git, also when dir is inside a linked worktree.
func CommonDir(dir string) string { return abs(dir, run(dir, "rev-parse", "--git-common-dir")) }

// GitDir is the worktree's own git directory: /repo/.git in the main
// checkout, /repo/.git/worktrees/<name> in a linked worktree.
func GitDir(dir string) string { return abs(dir, run(dir, "rev-parse", "--git-dir")) }

// Branch is the checked-out branch, or "" when HEAD is detached.
func Branch(dir string) string {
	b := run(dir, "rev-parse", "--abbrev-ref", "HEAD")
	if b == "HEAD" {
		return ""
	}
	return b
}

// ShortHead is the abbreviated commit id of HEAD.
func ShortHead(dir string) string { return run(dir, "rev-parse", "--short", "HEAD") }

// TopLevel is the root of the worktree containing dir.
func TopLevel(dir string) string { return run(dir, "rev-parse", "--show-toplevel") }

// OriginURL is the URL of the origin remote.
func OriginURL(dir string) string { return run(dir, "remote", "get-url", "origin") }

var remoteRe = regexp.MustCompile(`^(?:[a-z+]+://)?(?:[^@/]+@)?([^/:]+)(?::\d+)?[:/](.+?)(?:\.git)?/?$`)

// SourceFromRemote turns a git remote URL into an adc source URI.
func SourceFromRemote(remote string) string {
	m := remoteRe.FindStringSubmatch(strings.TrimSpace(remote))
	if m == nil {
		return ""
	}
	host, p := strings.ToLower(m[1]), m[2]
	// Proxied remotes such as http://proxy@127.0.0.1:port/git/owner/repo.
	if host == "127.0.0.1" || host == "localhost" {
		p = strings.TrimPrefix(p, "git/")
		host = "github.com"
	}
	return "adc://" + host + "/" + strings.ToLower(p)
}
