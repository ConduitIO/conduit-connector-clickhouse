// Copyright © 2022 Meroxa, Inc. & Yalantis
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

//go:generate mockgen -destination mock/source.go -package mock . Iterator

package source

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/conduitio-labs/conduit-connector-clickhouse/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// driverName is a database driver name.
const driverName = "clickhouse"

// Iterator interface.
type Iterator interface {
	HasNext(context.Context) (bool, error)
	Next(context.Context) (opencdc.Record, error)
	Stop() error
}

// Source is a ClickHouse source plugin.
type Source struct {
	sdk.UnimplementedSource

	config Config

	// mu guards iterator. The SDK's read goroutine calls Read while Conduit
	// calls Teardown, and in SDK v0.18.1 Teardown does not wait for that
	// goroutine before it reaches this connector, so the two overlap.
	mu       sync.RWMutex
	iterator Iterator
}

// errNotOpen is returned by Read when the source was never opened or was torn
// down while the SDK's read goroutine was still running.
var errNotOpen = errors.New("source is not open or was torn down")

// NewSource initialises a new source.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the source configuration the SDK decodes into.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open parses the position and initializes the iterator.
func (s *Source) Open(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Info().Msg("Opening a ClickHouse Source...")

	pos, err := iterator.ParseSDKPosition(position)
	if err != nil {
		return fmt.Errorf("parse position: %w", err)
	}

	it, err := iterator.New(ctx, driverName, pos, iterator.Params{
		URL:            s.config.URL,
		Table:          s.config.Table,
		KeyColumns:     s.config.KeyColumns,
		OrderingColumn: s.config.OrderingColumn,
		Snapshot:       s.config.Snapshot,
		BatchSize:      s.config.BatchSize,
		Guarantee:      s.config.OrderingGuarantee,
	})
	if err != nil {
		return fmt.Errorf("new iterator: %w", err)
	}

	s.mu.Lock()
	s.iterator = it
	s.mu.Unlock()

	return nil
}

// Read returns the next record.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	sdk.Logger(ctx).Debug().Msg("Reading a record from ClickHouse Source...")

	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.iterator == nil {
		return opencdc.Record{}, errNotOpen
	}

	hasNext, err := s.iterator.HasNext(ctx)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("has next: %w", err)
	}

	if !hasNext {
		return opencdc.Record{}, sdk.ErrBackoffRetry
	}

	record, err := s.iterator.Next(ctx)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("next: %w", err)
	}

	return record, nil
}

// Ack logs the debug event with the position.
func (s *Source) Ack(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Debug().Str("position", string(position)).Msg("got ack")

	return nil
}

// Teardown gracefully shutdown connector.
func (s *Source) Teardown(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Tearing down the ClickHouse Source")

	s.mu.Lock()
	it := s.iterator
	s.iterator = nil
	s.mu.Unlock()

	if it != nil {
		if err := it.Stop(); err != nil {
			return fmt.Errorf("stop iterator: %w", err)
		}
	}

	return nil
}
