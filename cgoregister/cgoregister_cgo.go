// Copyright (c) Tailscale Inc & AUTHORS
// SPDX-License-Identifier: BSD-3-Clause

//go:build cgo

package cgoregister

import (
	"github.com/tailscale/sqlite"
	"github.com/tailscale/sqlite/cgosqlite"
)

func init() {
	cgosqlite.UsesAfterClose = &sqlite.UsesAfterClose
	sqlite.RegisterCGO(sqlite.CGOHooks{
		Open: cgosqlite.Open,
		SetLogCallback: func(cb sqlite.LogCallback) error {
			return cgosqlite.SetLogCallback(cgosqlite.LogCallback(cb))
		},
		SetAlwaysCopyBlob:   cgosqlite.SetAlwaysCopyBlob,
		SQLiteVersion:       cgosqlite.SQLiteVersion,
		SQLiteVersionNumber: cgosqlite.SQLiteVersionNumber,
	})
}
