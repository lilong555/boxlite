package boxlite

import (
	"context"
	"fmt"
	"time"

	sdk "github.com/boxlite-ai/boxlite/sdks/go"
	"github.com/boxlite-ai/runner/pkg/storage"
)

// StartCacheTier connects local cache misses and disk-pressure sweeps to GCS.
// The returned function joins the worker before the native runtime is closed.
func (c *Client) StartCacheTier(ctx context.Context, prefix string, high, low uint8) (func(), error) {
	if prefix == "" {
		return func() {}, nil
	}
	if low == 0 || low >= high || high > 100 {
		return nil, fmt.Errorf("immutable cache needs 0 < low < high <= 100 watermarks")
	}
	store, err := storage.NewImageColdStore(prefix)
	if err != nil {
		return nil, err
	}
	work, cancel := context.WithCancel(ctx)
	err = c.runtime.ConfigureRunnerCacheTier(prefix, func(op sdk.RunnerCacheOperation, uri, scope, digest, path string, gen int64) (int64, error) {
		transfer, done := context.WithTimeout(work, 30*time.Minute)
		defer done()
		var err error
		switch op {
		case sdk.StoreImage:
			var object string
			object, gen, err = store.PutImage(transfer, scope, digest, path)
			if err == nil && uri != object {
				err = fmt.Errorf("cold image URI does not match the configured prefix")
			}
		case sdk.FetchImage:
			err = store.GetImage(transfer, uri, gen, scope, digest, path)
		case sdk.RetainCheckpoint:
			err = store.GCS.RetainCheckpoint(transfer, uri, gen, digest)
		case sdk.FetchCheckpoint:
			err = store.GCS.FetchCheckpoint(transfer, uri, gen, digest, path)
		default:
			err = fmt.Errorf("unknown immutable transfer operation %d", op)
		}
		if err != nil {
			c.logger.Error("Immutable cache transfer failed", "object", uri, "generation", gen, "error", err)
		}
		return gen, err
	})
	if err != nil {
		cancel()
		return nil, err
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		timer := time.NewTicker(time.Minute)
		defer timer.Stop()
		for {
			bytes, err := c.runtime.TrimRunnerCache(high, low)
			if err != nil && work.Err() == nil {
				c.logger.Warn("Immutable cache sweep failed", "error", err)
			}
			if bytes > 0 {
				c.logger.Info("Reclaimed immutable cache", "allocatedBytes", bytes)
			}
			select {
			case <-work.Done():
				return
			case <-timer.C:
			}
		}
	}()
	return func() { cancel(); <-stopped }, nil
}
