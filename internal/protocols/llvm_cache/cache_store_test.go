package llvm_cache

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/cirruslabs/omni-cache/pkg/storage"
	urlproxy "github.com/cirruslabs/omni-cache/pkg/url-proxy"
	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/stretchr/testify/require"
)

type slowMemoryBackend struct {
	mu       sync.Mutex
	objects  map[string][]byte
	puts     map[string]int
	putDelay time.Duration
	release  chan struct{}
	failPuts bool
	server   *httptest.Server
}

func newSlowMemoryBackend(t *testing.T, putDelay time.Duration) *slowMemoryBackend {
	t.Helper()

	b := &slowMemoryBackend{
		objects:  map[string][]byte{},
		puts:     map[string]int{},
		putDelay: putDelay,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /upload/{key...}", func(w http.ResponseWriter, r *http.Request) {
		key, _ := url.PathUnescape(r.PathValue("key"))
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if b.failPuts {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if b.release != nil {
			<-b.release
		}
		time.Sleep(b.putDelay)

		b.mu.Lock()
		b.objects[key] = data
		b.puts[key]++
		b.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /download/{key...}", func(w http.ResponseWriter, r *http.Request) {
		key, _ := url.PathUnescape(r.PathValue("key"))
		b.mu.Lock()
		data, ok := b.objects[key]
		b.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
	})

	b.server = httptest.NewServer(mux)
	t.Cleanup(b.server.Close)
	return b
}

func (b *slowMemoryBackend) UploadURL(_ context.Context, key string, _ map[string]string) (*storage.URLInfo, error) {
	return &storage.URLInfo{URL: b.server.URL + "/upload/" + url.PathEscape(key)}, nil
}

func (b *slowMemoryBackend) DownloadURLs(_ context.Context, key string) ([]*storage.URLInfo, error) {
	return []*storage.URLInfo{{URL: b.server.URL + "/download/" + url.PathEscape(key)}}, nil
}

func (b *slowMemoryBackend) CacheInfo(_ context.Context, key string, _ []string) (*storage.CacheInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.objects[key]
	if !ok {
		return nil, storage.ErrCacheNotFound
	}
	return &storage.CacheInfo{Key: key, SizeBytes: int64(len(data))}, nil
}

func (b *slowMemoryBackend) putsFor(key string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.puts[key]
}

func newTestCacheStore(t *testing.T, backend *slowMemoryBackend) *cacheStore {
	t.Helper()
	proxy := urlproxy.NewProxy(urlproxy.WithHTTPClient(backend.server.Client()))
	return newCacheStore(backend, proxy)
}

func TestConcurrentUploadsOfSameKeySendOnePut(t *testing.T) {
	backend := newSlowMemoryBackend(t, 200*time.Millisecond)
	store := newTestCacheStore(t, backend)

	key := casStorageKey("same-object")
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, store.upload(t.Context(), key, []byte("data")))
		}()
	}
	wg.Wait()

	require.Equal(t, 1, backend.putsFor(key))
}

func TestRepeatedUploadOfStoredKeySendsNoPut(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	store := newTestCacheStore(t, backend)

	key := casStorageKey("object")
	for i := 0; i < 5; i++ {
		require.NoError(t, store.upload(t.Context(), key, []byte("data")))
	}

	require.Equal(t, 1, backend.putsFor(key))
}

func TestUploadOfDownloadedKeySendsNoPut(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	store := newTestCacheStore(t, backend)

	key := casStorageKey("object")
	backend.objects[key] = []byte("data")
	_, err := store.download(t.Context(), key)
	require.NoError(t, err)
	require.NoError(t, store.upload(t.Context(), key, []byte("data")))

	require.Equal(t, 0, backend.putsFor(key))
}

func TestFailedUploadIsTriedAgain(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	store := newTestCacheStore(t, backend)

	key := casStorageKey("object")
	backend.failPuts = true
	require.Error(t, store.upload(t.Context(), key, []byte("data")))

	backend.failPuts = false
	require.NoError(t, store.upload(t.Context(), key, []byte("data")))
	require.Equal(t, 1, backend.putsFor(key))
}

func TestUploadAfterStoredKeyExpiresSendsPutAgain(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	store := newTestCacheStore(t, backend)
	store.stored = expirable.NewLRU[string, struct{}](10, nil, 50*time.Millisecond)

	key := casStorageKey("object")
	require.NoError(t, store.upload(t.Context(), key, []byte("data")))
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, store.upload(t.Context(), key, []byte("data")))

	require.Equal(t, 2, backend.putsFor(key))
}

func TestKeyValueUploadsAreNotSkipped(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	store := newTestCacheStore(t, backend)

	key := kvStorageKey([]byte("cache-key"))
	require.NoError(t, store.upload(t.Context(), key, []byte("first")))
	require.NoError(t, store.upload(t.Context(), key, []byte("second")))

	require.Equal(t, 2, backend.putsFor(key))
	data, err := store.download(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, []byte("second"), data)
}

func TestUploadAfterConfirmedMissSendsPutAgain(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	store := newTestCacheStore(t, backend)

	key := casStorageKey("object")
	require.NoError(t, store.upload(t.Context(), key, []byte("data")))

	backend.mu.Lock()
	delete(backend.objects, key)
	backend.mu.Unlock()
	_, err := store.download(t.Context(), key)
	require.ErrorIs(t, err, storage.ErrCacheNotFound)

	require.NoError(t, store.upload(t.Context(), key, []byte("data")))
	require.Equal(t, 2, backend.putsFor(key))
}

func TestCanceledUploadDoesNotFailOtherCallers(t *testing.T) {
	backend := newSlowMemoryBackend(t, 0)
	backend.release = make(chan struct{})
	store := newTestCacheStore(t, backend)

	key := casStorageKey("object")
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	firstErr := make(chan error, 1)
	go func() { firstErr <- store.upload(firstCtx, key, []byte("data")) }()
	time.Sleep(50 * time.Millisecond)

	secondErr := make(chan error, 1)
	go func() { secondErr <- store.upload(t.Context(), key, []byte("data")) }()
	time.Sleep(50 * time.Millisecond)

	cancelFirst()
	require.ErrorIs(t, <-firstErr, context.Canceled)
	close(backend.release)
	require.NoError(t, <-secondErr)
}
