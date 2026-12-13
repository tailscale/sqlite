// Copyright (c) Tailscale Inc & AUTHORS
// SPDX-License-Identifier: BSD-3-Clause

//go:build cgo

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// TestCgoFlagsMatch verifies that cmd/sqlite3/main.go and
// cgosqlite/cgosqlite.go stay in sync on #cgo directives.
func TestCgoFlagsMatch(t *testing.T) {
	gotMain := readCgoDirectives(t, "main.go")
	gotCgo := readCgoDirectives(t, filepath.Join("..", "..", "cgosqlite", "cgosqlite.go"))

	mainOnly := []string{
		"#cgo CFLAGS: -I${SRCDIR}/../../cgosqlite",
		"#cgo CFLAGS: -DTAILSCALE_CGO_SHELL",
	}
	cgoOnly := []string{
		"#cgo sqlite_trunk CFLAGS: -DSQLITE_TRUNK",
		"#cgo sqlite_enable_tmstmpvfs CFLAGS: -DSQLITE_EXTRA_INIT=sqlite3_register_tmstmpvfs",
		"#cgo sqlite_enable_tmstmpvfs CFLAGS: -DSQLITE_TMSTMPVFS_STATIC=1",
	}

	gotMain = removeExpected(t, "cmd/sqlite3/main.go", gotMain, mainOnly)
	gotCgo = removeExpected(t, "cgosqlite/cgosqlite.go", gotCgo, cgoOnly)

	if !slices.Equal(gotMain, gotCgo) {
		t.Fatalf("#cgo directives drifted between cmd/sqlite3/main.go and cgosqlite/cgosqlite.go:\n\ncmd/sqlite3/main.go:\n%s\n\ncgosqlite/cgosqlite.go:\n%s",
			strings.Join(gotMain, "\n"),
			strings.Join(gotCgo, "\n"))
	}
}

func readCgoDirectives(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#cgo ") {
			out = append(out, line)
		}
	}
	return out
}

func removeExpected(t *testing.T, file string, directives, expected []string) []string {
	t.Helper()
	filtered := slices.Clone(directives)
	for _, want := range expected {
		idx := slices.Index(filtered, want)
		if idx < 0 {
			t.Errorf("expected directive %q not found in %s", want, file)
			continue
		}
		filtered = slices.Delete(filtered, idx, idx+1)
	}
	return filtered
}

func TestSQLite3CLI(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "sqlite3")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}

	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}

	t.Run("version", func(t *testing.T) {
		out, err := exec.Command(bin, "--version").CombinedOutput()
		if err != nil {
			t.Fatalf("sqlite3 --version failed: %v\n%s", err, out)
		}
		got := strings.TrimSpace(string(out))
		if !strings.HasPrefix(got, "3.") {
			t.Fatalf("unexpected --version output: %q", got)
		}
		if strings.Contains(got, "WARNING:") {
			t.Fatalf("unexpected warning in --version output: %q", got)
		}
	})

	t.Run("stdin_and_query", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "test.db")
		cmd := exec.Command(bin, dbPath)
		cmd.Stdin = strings.NewReader(strings.Join([]string{
			"PRAGMA synchronous = OFF;",
			"PRAGMA journal_mode = OFF;",
			"CREATE TABLE kv (k TEXT PRIMARY KEY, v INT);",
			"INSERT INTO kv (k, v) VALUES ('a', 1), ('b', 2);",
		}, "\n") + "\n")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("applying SQL via stdin failed: %v\n%s", err, out)
		}

		out, err := exec.Command(bin, dbPath, "SELECT k, v FROM kv ORDER BY k;").CombinedOutput()
		if err != nil {
			t.Fatalf("querying db failed: %v\n%s", err, out)
		}
		want := "a|1\nb|2"
		if got := strings.TrimSpace(string(out)); got != want {
			t.Fatalf("query output = %q; want %q", got, want)
		}
	})

	t.Run("syntax_error_exits_nonzero", func(t *testing.T) {
		out, err := exec.Command(bin, ":memory:", "INVALID SQL;").CombinedOutput()
		if err == nil {
			t.Fatalf("expected non-zero exit for invalid SQL, got success: %s", out)
		}
	})
}
