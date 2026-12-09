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

// Package config holds the configuration shared by the ClickHouse source and
// destination. The parameter names are the ones the connector has always
// used (url, table, keyColumns), so existing pipelines keep working.
package config

import (
	"context"
	"errors"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"
)

const (
	// URL is the configuration name of the url.
	URL = "url"
	// Table is the configuration name of the table.
	Table = "table"
	// KeyColumns is the configuration name of key column names (for the destination),
	// or of the names of the columns to build the record.Key (for the source), separated by commas.
	KeyColumns = "keyColumns"
)

// Config is the configuration needed to connect to ClickHouse database.
type Config struct {
	// URL is the connection string of the ClickHouse database, for example
	// `clickhouse://user:password@host:9000/database`. The database in the
	// URL is the database the table lives in.
	URL string `json:"url" validate:"required"`
	// Table is the name of the table to read from or write to.
	Table string `json:"table" validate:"required"`
	// KeyColumns are the names of the key columns, separated by commas.
	KeyColumns []string `json:"keyColumns"`
}

// Validate checks that the URL parses.
func (c Config) Validate() error {
	var errs []error
	if _, err := clickhouse.ParseDSN(c.URL); err != nil {
		errs = append(errs, fmt.Errorf("%q is not a valid ClickHouse URL: %w", URL, err))
	}

	return errors.Join(errs...)
}

// Database returns the database named in the URL, or "" for the default.
func (c Config) Database(_ context.Context) (string, error) {
	opts, err := clickhouse.ParseDSN(c.URL)
	if err != nil {
		return "", fmt.Errorf("parse dsn: %w", err)
	}

	return opts.Auth.Database, nil
}

const (
	// OrderingColumn is the source's configuration name of the ordering column.
	OrderingColumn = "orderingColumn"
	// OrderingGuarantee is the source's configuration name of the ordering declaration.
	OrderingGuarantee = "ordering.guarantee"
	// Snapshot is the source's configuration name of the snapshot switch.
	Snapshot = "snapshot"
	// BatchSize is the source's configuration name of the batch size.
	BatchSize = "batchSize"
)
