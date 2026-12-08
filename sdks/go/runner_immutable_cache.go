//go:build boxlite_runner

package boxlite

/*
#include "bridge.h"
#include <stdint.h>
#include <stdlib.h>
typedef int64_t (*RunnerTransfer)(uintptr_t,uint8_t,char*,char*,char*,char*,int64_t);
typedef void (*RunnerRelease)(uintptr_t);
extern int64_t goRunnerTransfer(uintptr_t,uint8_t,char*,char*,char*,char*,int64_t);
extern void goRunnerRelease(uintptr_t);
extern enum BoxliteErrorCode boxlite_internal_runner_cache_tier(CBoxliteRuntime*,const char*,uintptr_t,RunnerTransfer,RunnerRelease,CBoxliteError*);
extern enum BoxliteErrorCode boxlite_internal_runner_trim_cache(CBoxliteRuntime*,uint8_t,uint8_t,uint64_t*,CBoxliteError*);
static inline RunnerTransfer cbRunnerTransfer(void) { return goRunnerTransfer; }
static inline RunnerRelease cbRunnerRelease(void) { return goRunnerRelease; }
*/
import "C"

import (
	"fmt"
	"runtime/cgo"
	"unsafe"
)

// RunnerCacheOperation selects image upload, checkpoint retention or an exact generation read.
type RunnerCacheOperation uint8

const (
	StoreImage RunnerCacheOperation = iota + 1
	FetchImage
	RetainCheckpoint
	FetchCheckpoint
)

// RunnerCacheTransfer operates on a verified source or caller-owned private staging file.
type RunnerCacheTransfer func(operation RunnerCacheOperation, uri, scope, digest, path string, generation int64) (int64, error)

// ConfigureRunnerCacheTier registers a synchronous Go transfer callback for this local runtime.
func (r *Runtime) ConfigureRunnerCacheTier(prefix string, transfer RunnerCacheTransfer) error {
	if transfer == nil {
		return fmt.Errorf("missing cold image transport")
	}
	if err := validateArchiveArgument(prefix, "GCS image prefix", false); err != nil {
		return err
	}
	p := toCString(prefix)
	defer C.free(unsafe.Pointer(p))
	r.agentMu.RLock()
	defer r.agentMu.RUnlock()
	if r.agentClosed || r.handle == nil {
		return ErrRuntimeClosed
	}
	handle := r.handle
	token := cgo.NewHandle(transfer)
	var ce C.CBoxliteError
	if C.boxlite_internal_runner_cache_tier(handle, p, C.uintptr_t(token), C.cbRunnerTransfer(), C.cbRunnerRelease(), &ce) != C.Ok {
		return freeError(&ce)
	}
	return nil
}

// TrimRunnerCache runs one disk-pressure sweep and returns released allocated bytes.
func (r *Runtime) TrimRunnerCache(high, low uint8) (uint64, error) {
	r.agentMu.RLock()
	defer r.agentMu.RUnlock()
	if r.agentClosed || r.handle == nil {
		return 0, ErrRuntimeClosed
	}
	handle := r.handle
	var bytes C.uint64_t
	var ce C.CBoxliteError
	if C.boxlite_internal_runner_trim_cache(handle, C.uint8_t(high), C.uint8_t(low), &bytes, &ce) != C.Ok {
		return 0, freeError(&ce)
	}
	return uint64(bytes), nil
}

//export goRunnerTransfer
func goRunnerTransfer(token C.uintptr_t, op C.uint8_t, uri, scope, digest, path *C.char, generation C.int64_t) C.int64_t {
	transfer := cgo.Handle(token).Value().(RunnerCacheTransfer)
	value, err := transfer(RunnerCacheOperation(op), C.GoString(uri), C.GoString(scope), C.GoString(digest), C.GoString(path), int64(generation))
	if err != nil {
		return -1
	}
	return C.int64_t(value)
}

//export goRunnerRelease
func goRunnerRelease(token C.uintptr_t) { cgo.Handle(token).Delete() }
