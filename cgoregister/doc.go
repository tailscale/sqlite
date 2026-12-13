// Copyright (c) Tailscale Inc & AUTHORS
// SPDX-License-Identifier: BSD-3-Clause

// Package cgoregister registers the cgo-backed SQLite implementation from
// [github.com/tailscale/sqlite/cgosqlite] with [github.com/tailscale/sqlite]
// during init when cgo is enabled.
//
// Main and test packages that use [github.com/tailscale/sqlite] should blank
// import this package:
//
//	import _ "github.com/tailscale/sqlite/cgoregister"
package cgoregister
