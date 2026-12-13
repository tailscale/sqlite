// Copyright (c) Tailscale Inc & AUTHORS
// SPDX-License-Identifier: BSD-3-Clause

//go:build !cgo

// Command sqlite3 is the SQLite command-line shell built against the same
// SQLite version and configuration as github.com/tailscale/sqlite/cgosqlite.
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "sqlite3 requires CGO_ENABLED=1")
	os.Exit(1)
}
