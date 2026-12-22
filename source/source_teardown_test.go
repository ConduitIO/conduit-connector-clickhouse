// Copyright © 2026 Meroxa, Inc. & Yalantis
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"context"
	"net"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-clickhouse/config"
	"github.com/conduitio-labs/conduit-connector-clickhouse/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
	"github.com/matryer/is"
)

// teardownDeadline bounds how long Teardown may take once the source is stuck
// on the server. The SDK gives a reader 30 s before it reports
// sdk.source.reader_not_stopped and skips the connector's Teardown, so a source
// that needs anything near that has already failed the contract.
const teardownDeadline = 5 * time.Second

// stallProxy forwards TCP to a ClickHouse server and, once stalled, holds
// every byte in both directions. A query sent through it then blocks exactly
// where a server that stopped answering would block it.
type stallProxy struct {
	ln       net.Listener
	upstream string
	done     chan struct{}

	stalled        atomic.Bool
	stallAfterHelo atomic.Bool // stall right after the first reply of the server

	mu    sync.Mutex
	conns []net.Conn
}

func newStallProxy(t *testing.T, upstream string) *stallProxy {
	t.Helper()

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	p := &stallProxy{ln: ln, upstream: upstream, done: make(chan struct{})}

	go p.serve()
	t.Cleanup(p.close)

	return p
}

func (p *stallProxy) addr() string { return p.ln.Addr().String() }

// stall holds all traffic from now on, including new connections.
func (p *stallProxy) stall() { p.stalled.Store(true) }

// stallAfterHandshake lets the first reply of the server through (the
// handshake answer) and holds everything after it.
func (p *stallProxy) stallAfterHandshake() { p.stallAfterHelo.Store(true) }

func (p *stallProxy) close() {
	close(p.done)
	_ = p.ln.Close()

	p.mu.Lock()
	defer p.mu.Unlock()

	for _, c := range p.conns {
		_ = c.Close()
	}
}

func (p *stallProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}

		up, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.upstream)
		if err != nil {
			_ = c.Close()

			continue
		}

		p.mu.Lock()
		p.conns = append(p.conns, c, up)
		p.mu.Unlock()

		go p.pump(up, c, false)
		go p.pump(c, up, true)
	}
}

// pump copies src to dst. While the proxy is stalled it holds the bytes it has
// read until the proxy is closed.
func (p *stallProxy) pump(dst, src net.Conn, fromServer bool) {
	defer dst.Close()
	defer src.Close()

	buf := make([]byte, 32*1024)

	for {
		n, err := src.Read(buf)
		if n > 0 {
			if p.stalled.Load() {
				<-p.done

				return
			}

			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}

			if fromServer && p.stallAfterHelo.Load() {
				p.stalled.Store(true)
			}
		}

		if err != nil {
			return
		}
	}
}

// blockedIn waits until one goroutine's stack contains every fragment, so a
// test cannot pass because Teardown ran before the source reached the call it
// is meant to be stuck in.
func blockedIn(t *testing.T, fragments ...string) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	buf := make([]byte, 1<<20)

	for time.Now().Before(deadline) {
		stacks := string(buf[:runtime.Stack(buf, true)])

		for _, g := range strings.Split(stacks, "\n\n") {
			ok := true

			for _, f := range fragments {
				if !strings.Contains(g, f) {
					ok = false

					break
				}
			}

			if ok {
				return
			}
		}

		time.Sleep(20 * time.Millisecond)
	}

	t.Fatalf("no goroutine blocked in %v within 10s", fragments)
}

// teardownWithin runs Teardown and fails when it does not return in time.
func teardownWithin(t *testing.T, src sdk.Source) error {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- src.Teardown(context.Background()) }()

	select {
	case err := <-done:
		return err
	case <-time.After(teardownDeadline):
		buf := make([]byte, 1<<20)
		t.Fatalf("Teardown did not return within %s\n%s", teardownDeadline, buf[:runtime.Stack(buf, true)])

		return nil
	}
}

// newProxiedSource returns a source behind the real middleware (NewSource)
// that reads an existing table through a stall proxy. batch selects the SDK's
// read-ahead mode; without it the SDK passes Read straight through.
func newProxiedSource(t *testing.T, batch bool) (sdk.Source, *stallProxy) {
	t.Helper()

	cfg := prepareConfig(t, []string{"Int32Type"}, "Int32Type")
	realURL := cfg[config.URL]

	db, err := sqlx.Open(driverName, realURL)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(func() { _ = db.Close() })

	if err := createTable(db, cfg[config.Table]); err != nil {
		t.Fatalf("create table: %v", err)
	}

	t.Cleanup(func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + cfg[config.Table]) })

	u, err := url.Parse(realURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}

	p := newStallProxy(t, u.Host)

	u.Host = p.addr()
	cfg[config.URL] = u.String()

	if batch {
		cfg["sdk.batch.size"] = "10"
		cfg["sdk.batch.delay"] = "50ms"
	}

	src := NewSource()
	is.New(t).NoErr(test.ConfigureSource(context.Background(), src, cfg))

	return src, p
}

// TestSource_Teardown_ReadBlockedOnServer: the server stops answering while a
// Read is in flight. Teardown must cancel the read, return within seconds and
// leave the source closed, in both SDK read modes.
func TestSource_Teardown_ReadBlockedOnServer(t *testing.T) {
	for _, mode := range []struct {
		name  string
		batch bool
	}{{"batch", true}, {"passthrough", false}} {
		t.Run(mode.name, func(t *testing.T) {
			is := is.New(t)

			src, proxy := newProxiedSource(t, mode.batch)

			// The caller never cancels this context: only Teardown may stop the read.
			ctx := context.Background()
			is.NoErr(src.Open(ctx, nil))

			proxy.stall()

			readDone := make(chan error, 1)

			go func() {
				_, err := src.Read(ctx)
				readDone <- err
			}()

			// The read is stuck in the query, not before it.
			blockedIn(t, "(*Iterator).loadRows")

			is.NoErr(teardownWithin(t, src))

			select {
			case err := <-readDone:
				is.True(err != nil) // a torn-down source does not return a record
			case <-time.After(teardownDeadline):
				t.Fatal("Read did not return after Teardown")
			}

			is.True(src.Open(ctx, nil) != nil) // Open after Teardown errors
		})
	}
}

// TestSource_Teardown_OpenBlockedOnServer: the server stops answering during
// Open. Teardown must cancel the Open context and return, whether Open waits
// for the handshake (the server accepted the connection and never said hello)
// or for the answer to its first query.
func TestSource_Teardown_OpenBlockedOnServer(t *testing.T) {
	for _, tc := range []struct {
		name      string
		prepare   func(*stallProxy)
		blockedIn string // a goroutine must also be stuck here before Teardown
	}{
		{"handshake", (*stallProxy).stall, "clickhouse-go/v2.(*connect).handshake"},
		{"first query", (*stallProxy).stallAfterHandshake, "ch-go/proto.(*Reader).ReadFull"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)

			src, proxy := newProxiedSource(t, true)
			tc.prepare(proxy)

			openDone := make(chan error, 1)

			go func() { openDone <- src.Open(context.Background(), nil) }()

			// Open is stuck in its first query, and the call under it is stuck where
			// the server stopped answering (separate goroutines once connecting
			// honours the context, the same one before).
			blockedIn(t, "tableinfo.Describe")
			blockedIn(t, tc.blockedIn)

			is.NoErr(teardownWithin(t, src))

			select {
			case err := <-openDone:
				is.True(err != nil) // a cancelled Open fails, it does not report success
			case <-time.After(teardownDeadline):
				t.Fatal("Open did not return after Teardown")
			}

			is.True(src.Open(context.Background(), nil) != nil) // Open after Teardown errors
		})
	}
}

// TestSource_Teardown_WithoutOpen: Teardown on a source that was configured
// but never opened has nothing to release and must not fail.
func TestSource_Teardown_WithoutOpen(t *testing.T) {
	is := is.New(t)

	src, _ := newProxiedSource(t, true)

	is.NoErr(teardownWithin(t, src))
	is.True(src.Open(context.Background(), nil) != nil) // Open after Teardown errors
}

// TestSource_Teardown_AfterFailedOpen: Open fails (the table does not exist),
// then Teardown runs as the engine does after a failed start.
func TestSource_Teardown_AfterFailedOpen(t *testing.T) {
	is := is.New(t)

	cfg := prepareConfig(t, []string{"StringType"}, "StringType") // no table created

	src := NewSource()
	is.NoErr(test.ConfigureSource(context.Background(), src, cfg))

	is.True(src.Open(context.Background(), nil) != nil)
	is.NoErr(teardownWithin(t, src))
	is.True(src.Open(context.Background(), nil) != nil)
}
