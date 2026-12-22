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

package iterator

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jmoiron/sqlx"
)

// openDB opens the connection pool for url. It does what
// sql.Open("clickhouse", url) does, with one difference: a connection that is
// being established gives up when the context is cancelled.
//
// sql.Open(driver, dsn) opens connections through driver.Open(dsn), which has
// no context, and the ClickHouse handshake does not take one either, so a
// server that accepts the TCP connection and never answers the hello held the
// caller for the dial timeout (30 s by default). Teardown cancels the context
// Open runs with and the SDK waits only 30 s for Open to return before it
// reports sdk.source.reader_not_stopped and skips the connector's Teardown.
func openDB(driverName, url string) (*sqlx.DB, error) {
	opts, err := clickhouse.ParseDSN(url)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}

	// The same client comment sql.Open("clickhouse", dsn) sets.
	opts.ClientInfo.Comment = []string{"database/sql"}

	return sqlx.NewDb(sql.OpenDB(&ctxConnector{inner: clickhouse.Connector(opts)}), driverName), nil
}

// ctxConnector makes Connect return when the context is done, even when the
// inner connect is still in the handshake.
type ctxConnector struct {
	inner driver.Connector
}

type connectResult struct {
	conn driver.Conn
	err  error
}

// Connect returns the context's error as soon as the context is done. The
// abandoned connect finishes (or times out at the driver's dial timeout) in
// its own goroutine, which closes the connection if it did get one: nothing
// leaks beyond that bounded wait.
func (c *ctxConnector) Connect(ctx context.Context) (driver.Conn, error) {
	done := make(chan connectResult, 1)

	go func() {
		conn, err := c.inner.Connect(ctx)
		done <- connectResult{conn: conn, err: err}
	}()

	select {
	case r := <-done:
		return r.conn, r.err
	case <-ctx.Done():
		go func() {
			if r := <-done; r.conn != nil {
				_ = r.conn.Close()
			}
		}()

		return nil, ctx.Err()
	}
}

// Driver returns the inner connector's driver.
func (c *ctxConnector) Driver() driver.Driver { return c.inner.Driver() }
