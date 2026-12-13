// Copyright (c) Tailscale Inc & AUTHORS
// SPDX-License-Identifier: BSD-3-Clause

//go:build cgo

// Command sqlite3 is the SQLite command-line shell built against the same
// SQLite version and configuration as github.com/tailscale/sqlite/cgosqlite.
package main

/*
#cgo CFLAGS: -I${SRCDIR}/../../cgosqlite
#cgo CFLAGS: -DTAILSCALE_CGO_SHELL

// Keep these #cgo directives in sync with cgosqlite/cgosqlite.go;
// TestCgoFlagsMatch verifies they do not drift.
#cgo CFLAGS: -DSQLITE_THREADSAFE=2
#cgo CFLAGS: -DSQLITE_DQS=0
#cgo CFLAGS: -DSQLITE_DEFAULT_MEMSTATUS=0
#cgo CFLAGS: -DSQLITE_DEFAULT_WAL_SYNCHRONOUS=1
#cgo CFLAGS: -DSQLITE_LIKE_DOESNT_MATCH_BLOBS
#cgo CFLAGS: -DSQLITE_MAX_EXPR_DEPTH=0
#cgo CFLAGS: -DSQLITE_OMIT_DEPRECATED
#cgo CFLAGS: -DSQLITE_OMIT_PROGRESS_CALLBACK
#cgo CFLAGS: -DSQLITE_OMIT_SHARED_CACHE
#cgo CFLAGS: -DSQLITE_USE_ALLOCA
#cgo CFLAGS: -DSQLITE_OMIT_AUTOINIT
#cgo CFLAGS: -DSQLITE_OMIT_LOAD_EXTENSION
#cgo CFLAGS: -DSQLITE_ENABLE_FTS5
#cgo CFLAGS: -DSQLITE_ENABLE_RTREE
#cgo CFLAGS: -DSQLITE_ENABLE_JSON1
#cgo CFLAGS: -DSQLITE_ENABLE_SESSION
#cgo CFLAGS: -DSQLITE_ENABLE_SNAPSHOT
#cgo CFLAGS: -DSQLITE_ENABLE_PREUPDATE_HOOK
#cgo CFLAGS: -DSQLITE_ENABLE_COLUMN_METADATA
#cgo CFLAGS: -DSQLITE_ENABLE_STAT4
#cgo CFLAGS: -DSQLITE_ENABLE_DBSTAT_VTAB=1
#cgo CFLAGS: -DSQLITE_TEMP_STORE=1
#cgo CFLAGS: -DHAVE_USLEEP=1
#cgo CFLAGS: -D_XOPEN_SOURCE=600
#cgo CFLAGS: -D_DARWIN_C_SOURCE=1
#cgo CFLAGS: -Wno-unknown-warning-option
#cgo CFLAGS: -Wno-stringop-overread
#cgo linux LDFLAGS: -lm
#cgo sqlite_enable_api_armor CFLAGS: -DSQLITE_ENABLE_API_ARMOR

#include <stdio.h>
#include <stdlib.h>

extern int sqlite3_shutdown(void);
extern int sqlite3_shell(int argc, char **argv);

static void set_arg(char **argv, int i, char *arg) {
	argv[i] = arg;
}

static int run_sqlite3_shell(int argc, char **argv) {
	int rc = sqlite3_shell(argc, argv);
	fflush(NULL);
	return rc;
}
*/
import "C"
import (
	"os"
	"unsafe"

	_ "github.com/tailscale/sqlite/cgosqlite"
)

func main() {
	// cgosqlite.init calls sqlite3_initialize, but shell.c expects SQLite
	// to be uninitialized so it can call sqlite3_config before initializing.
	C.sqlite3_shutdown()

	argc := len(os.Args)
	argv := (**C.char)(C.calloc(C.size_t(argc+1), C.size_t(unsafe.Sizeof((*C.char)(nil)))))
	if argv == nil {
		panic("calloc failed")
	}
	cstrs := make([]*C.char, argc)
	for i, arg := range os.Args {
		cs := C.CString(arg)
		cstrs[i] = cs
		C.set_arg(argv, C.int(i), cs)
	}
	rc := C.run_sqlite3_shell(C.int(argc), argv)
	for _, cs := range cstrs {
		C.free(unsafe.Pointer(cs))
	}
	C.free(unsafe.Pointer(argv))
	os.Exit(int(rc))
}
