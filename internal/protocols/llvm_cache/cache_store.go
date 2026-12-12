package llvm_cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cirruslabs/omni-cache/pkg/stats"
	"github.com/cirruslabs/omni-cache/pkg/storage"
	urlproxy "github.com/cirruslabs/omni-cache/pkg/url-proxy"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"golang.org/x/sync/singleflight"
)

const (
	storedKeysSize = 100_000
	storedKeysTTL  = time.Hour
)

type cacheStore struct {
	backend  storage.BlobStorageBackend
	proxy    *urlproxy.Proxy
	inflight singleflight.Group
	stored   *expirable.LRU[string, struct{}]
}

func newCacheStore(backend storage.BlobStorageBackend, proxy *urlproxy.Proxy) *cacheStore {
	return &cacheStore{
		backend: backend,
		proxy:   proxy,
		stored:  expirable.NewLRU[string, struct{}](storedKeysSize, nil, storedKeysTTL),
	}
}

func (s *cacheStore) download(ctx context.Context, key string) ([]byte, error) {
	if s.backend == nil {
		return nil, fmt.Errorf("storage backend is nil")
	}

	// Pre-flight CacheInfo to surface ErrCacheNotFound consistently across backends.
	if _, err := s.backend.CacheInfo(ctx, key, nil); err != nil {
		if errors.Is(err, storage.ErrCacheNotFound) {
			s.stored.Remove(key)
			stats.Default().RecordCacheMiss()
			return nil, storage.ErrCacheNotFound
		}
		return nil, err
	}
	stats.Default().RecordCacheHit()

	infos, err := s.backend.DownloadURLs(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(infos) == 0 {
		return nil, fmt.Errorf("no download URLs returned")
	}

	var lastErr error
	for _, info := range infos {
		var buffer bytes.Buffer
		if err := s.proxy.DownloadToWriter(ctx, info, key, &buffer); err == nil {
			if isCASKey(key) {
				s.stored.Add(key, struct{}{})
			}
			return buffer.Bytes(), nil
		} else {
			lastErr = err
		}
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, fmt.Errorf("download failed")
}

func (s *cacheStore) upload(ctx context.Context, key string, data []byte) error {
	if !isCASKey(key) {
		return s.put(ctx, key, data)
	}
	for attempt := 0; ; attempt++ {
		if _, ok := s.stored.Get(key); ok {
			return nil
		}
		_, err, _ := s.inflight.Do(key, func() (any, error) {
			if _, ok := s.stored.Get(key); ok {
				return nil, nil
			}
			if err := s.put(ctx, key, data); err != nil {
				return nil, err
			}
			s.stored.Add(key, struct{}{})
			return nil, nil
		})
		if err == nil || attempt > 0 || ctx.Err() != nil || !isContextError(err) {
			return err
		}
	}
}

func isCASKey(key string) bool {
	return strings.HasPrefix(key, casPrefix)
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (s *cacheStore) put(ctx context.Context, key string, data []byte) error {
	if s.backend == nil {
		return fmt.Errorf("storage backend is nil")
	}
	info, err := s.backend.UploadURL(ctx, key, nil)
	if err != nil {
		return err
	}
	return s.proxy.UploadFromReader(ctx, info, key, bytes.NewReader(data), int64(len(data)))
}
