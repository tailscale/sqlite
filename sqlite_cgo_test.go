//go:build cgo

package sqlite

import (
	"sync"
	"testing"

	"github.com/tailscale/sqlite/cgosqlite"
	"github.com/tailscale/sqlite/sqliteh"
)

// ensure LogCallback is convertible to cgosqlite.LogCallback
var _ cgosqlite.LogCallback = cgosqlite.LogCallback(LogCallback(func(code sqliteh.Code, msg string) {}))

func TestSetLogCallback(t *testing.T) {
	var mu sync.Mutex
	var logs []string

	err := SetLogCallback(func(code sqliteh.Code, msg string) {
		mu.Lock()
		defer mu.Unlock()
		logs = append(logs, msg)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer SetLogCallback(nil)

	db := openTestDB(t)

	_, err = db.Exec("SELECT * FROM nonexistent_table")
	if err == nil {
		t.Fatal("expected error from invalid SQL")
	}

	mu.Lock()
	gotLogs := len(logs) > 0
	mu.Unlock()

	if !gotLogs {
		t.Fatal("expected to receive log messages")
	}
}

func TestCGOHooksRegistered(t *testing.T) {
	if got, want := SQLiteVersion(), cgosqlite.SQLiteVersion(); got == "" || got != want {
		t.Errorf("SQLiteVersion() = %q, want %q", got, want)
	}
	if got, want := SQLiteVersionNumber(), cgosqlite.SQLiteVersionNumber(); got == 0 || got != want {
		t.Errorf("SQLiteVersionNumber() = %d, want %d", got, want)
	}
	SetAlwaysCopyBlob(true)
	defer SetAlwaysCopyBlob(false)
}

func TestRegisterCGOAppliesPending(t *testing.T) {
	cgoMu.Lock()
	savedHooks := cgoHooks
	savedCopySet := pendingCopyBlobSet
	savedCopy := pendingCopyBlob
	savedLogSet := pendingLogCBSet
	savedLog := pendingLogCB
	cgoHooks = CGOHooks{}
	pendingCopyBlobSet = false
	pendingCopyBlob = false
	pendingLogCBSet = false
	pendingLogCB = nil
	cgoMu.Unlock()

	t.Cleanup(func() {
		cgoMu.Lock()
		cgoHooks = savedHooks
		pendingCopyBlobSet = savedCopySet
		pendingCopyBlob = savedCopy
		pendingLogCBSet = savedLogSet
		pendingLogCB = savedLog
		cgoMu.Unlock()
	})

	if got := SQLiteVersion(); got != "" {
		t.Fatalf("SQLiteVersion() before registration = %q, want empty", got)
	}
	if got := SQLiteVersionNumber(); got != 0 {
		t.Fatalf("SQLiteVersionNumber() before registration = %d, want 0", got)
	}

	SetAlwaysCopyBlob(true)
	var logCalled bool
	if err := SetLogCallback(func(sqliteh.Code, string) { logCalled = true }); err != nil {
		t.Fatalf("SetLogCallback before registration: %v", err)
	}

	var gotCopyBlob bool
	var gotLogCB LogCallback
	RegisterCGO(CGOHooks{
		SetAlwaysCopyBlob: func(b bool) { gotCopyBlob = b },
		SetLogCallback: func(cb LogCallback) error {
			gotLogCB = cb
			return nil
		},
		SQLiteVersion:       func() string { return "test-ver" },
		SQLiteVersionNumber: func() int { return 12345 },
	})

	if !gotCopyBlob {
		t.Errorf("pending SetAlwaysCopyBlob(true) was not applied on RegisterCGO")
	}
	if gotLogCB == nil {
		t.Fatalf("pending SetLogCallback was not applied on RegisterCGO")
	}
	gotLogCB(sqliteh.SQLITE_OK, "hi")
	if !logCalled {
		t.Errorf("registered log callback was not invoked")
	}
	if got := SQLiteVersion(); got != "test-ver" {
		t.Errorf("SQLiteVersion() = %q, want %q", got, "test-ver")
	}
	if got := SQLiteVersionNumber(); got != 12345 {
		t.Errorf("SQLiteVersionNumber() = %d, want 12345", got)
	}
}
