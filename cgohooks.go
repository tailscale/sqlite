// Copyright (c) Tailscale Inc & AUTHORS
// SPDX-License-Identifier: BSD-3-Clause

package sqlite

import (
	"sync"

	"github.com/tailscale/sqlite/sqliteh"
)

// CGOHooks holds the cgo-backed SQLite implementation functions registered by
// [RegisterCGO].
type CGOHooks struct {
	Open                sqliteh.OpenFunc
	SetLogCallback      func(LogCallback) error
	SetAlwaysCopyBlob   func(bool)
	SQLiteVersion       func() string
	SQLiteVersionNumber func() int
}

var (
	cgoMu              sync.Mutex
	cgoHooks           CGOHooks
	pendingCopyBlobSet bool
	pendingCopyBlob    bool
	pendingLogCBSet    bool
	pendingLogCB       LogCallback
)

// RegisterCGO registers the cgo-backed SQLite implementation hooks.
// It is typically called during init by importing
// _ "github.com/tailscale/sqlite/cgoregister".
// Any settings configured via [SetAlwaysCopyBlob] or [SetLogCallback] before
// registration are applied immediately.
func RegisterCGO(h CGOHooks) {
	cgoMu.Lock()
	cgoHooks = h
	if h.Open != nil {
		Open = h.Open
	}
	applyCopyBlob := pendingCopyBlobSet
	copyBlob := pendingCopyBlob
	applyLogCB := pendingLogCBSet
	logCB := pendingLogCB
	cgoMu.Unlock()

	if applyCopyBlob && h.SetAlwaysCopyBlob != nil {
		h.SetAlwaysCopyBlob(copyBlob)
	}
	if applyLogCB && h.SetLogCallback != nil {
		_ = h.SetLogCallback(logCB)
	}
}

// SetLogCallback sets the global SQLite log callback.
// If callback is nil, logs are discarded.
// If cgo hooks are not yet registered, the callback is applied upon registration.
func SetLogCallback(callback LogCallback) error {
	cgoMu.Lock()
	fn := cgoHooks.SetLogCallback
	pendingLogCBSet = true
	pendingLogCB = callback
	cgoMu.Unlock()
	if fn != nil {
		return fn(callback)
	}
	return nil
}

// SetAlwaysCopyBlob configures whether cgo SQLite copies blob columns instead
// of returning slices aliasing SQLite's internal memory.
// If cgo hooks are not yet registered, the setting is applied upon registration.
func SetAlwaysCopyBlob(b bool) {
	cgoMu.Lock()
	fn := cgoHooks.SetAlwaysCopyBlob
	pendingCopyBlobSet = true
	pendingCopyBlob = b
	cgoMu.Unlock()
	if fn != nil {
		fn(b)
	}
}

// SQLiteVersion reports SQLITE_VERSION, or "" if cgo SQLite is not registered.
func SQLiteVersion() string {
	cgoMu.Lock()
	fn := cgoHooks.SQLiteVersion
	cgoMu.Unlock()
	if fn == nil {
		return ""
	}
	return fn()
}

// SQLiteVersionNumber reports SQLITE_VERSION_NUMBER, or 0 if cgo SQLite is not
// registered.
func SQLiteVersionNumber() int {
	cgoMu.Lock()
	fn := cgoHooks.SQLiteVersionNumber
	cgoMu.Unlock()
	if fn == nil {
		return 0
	}
	return fn()
}
