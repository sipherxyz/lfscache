package server

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFetchUsesOneConnectionPerParallelDownload checks that parallel upstream
// downloads do not share one connection, also when the upstream offers HTTP/2,
// and that the connections are kept for the next downloads. The speed of one
// connection to the object storage is limited, so the total speed of the cache
// grows with the number of connections.
func TestFetchUsesOneConnectionPerParallelDownload(t *testing.T) {
	const parallel = 16

	var (
		mu       sync.Mutex
		arrived  int
		allHere  chan struct{}
		protos   = map[string]bool{}
		newConns int32
	)
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		protos[r.Proto] = true
		gate := allHere
		arrived++
		if arrived == parallel {
			close(gate)
		}
		mu.Unlock()

		// hold every download until all of them are on the wire
		<-gate
		w.Write([]byte(r.URL.Path[1:]))
	}))
	upstream.EnableHTTP2 = true
	upstream.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			atomic.AddInt32(&newConns, 1)
		}
	}
	upstream.StartTLS()
	defer upstream.Close()

	dir, err := ioutil.TempDir("", "")
	require.NoError(t, err)
	defer os.RemoveAll(dir)

	s, err := New(log.NewNopLogger(), upstream.URL, dir)
	require.NoError(t, err)

	roots := x509.NewCertPool()
	roots.AddCert(upstream.Certificate())
	s.client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: roots}

	round := func(number int) {
		mu.Lock()
		arrived, allHere = 0, make(chan struct{})
		mu.Unlock()

		var wg sync.WaitGroup
		for i := 0; i < parallel; i++ {
			data := fmt.Sprintf("object %d of round %d", i, number)
			sum := sha256.Sum256([]byte(data))
			oid := hex.EncodeToString(sum[:])

			cr, cw, _, err := s.cache.Get(oid)
			require.NoError(t, err)
			cr.Close()

			wg.Add(1)
			go func() {
				defer wg.Done()
				objectURL := upstream.URL + "/" + url.PathEscape(data)
				assert.NoError(t, s.fetch(cw, oid, objectURL, len(data), http.Header{}))
			}()
		}
		wg.Wait()
	}

	round(1)
	assert.Equal(t, map[string]bool{"HTTP/1.1": true}, protos)
	assert.EqualValues(t, parallel, atomic.LoadInt32(&newConns), "one connection for each parallel download")

	round(2)
	assert.EqualValues(t, parallel, atomic.LoadInt32(&newConns), "the next downloads reuse the connections")
}
