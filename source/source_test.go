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

package source

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-clickhouse/source/mock"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"go.uber.org/mock/gomock"
)

func TestSource_Read(t *testing.T) {
	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	st := make(opencdc.StructuredData)
	st["key"] = "value"

	record := opencdc.Record{
		Position: opencdc.Position(`{"last_processed_element_value": 1}`),
		Metadata: nil,
		Key:      st,
		Payload:  opencdc.Change{After: st},
	}

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().HasNext(ctx).Return(true, nil)
	it.EXPECT().Next(ctx).Return(record, nil)

	s := Source{
		iterator: it,
	}

	r, err := s.Read(ctx)
	is.NoErr(err)

	is.Equal(r, record)
}

func TestSource_Read_hasNextFail(t *testing.T) {
	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().HasNext(ctx).Return(true, errors.New("get data: fail"))

	s := Source{
		iterator: it,
	}

	_, err := s.Read(ctx)
	is.Equal(err.Error(), "has next: get data: fail")
}

func TestSource_Read_nextFail(t *testing.T) {
	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().HasNext(ctx).Return(true, nil)
	it.EXPECT().Next(ctx).Return(opencdc.Record{}, errors.New("key is not exist"))

	s := Source{
		iterator: it,
	}

	_, err := s.Read(ctx)
	is.Equal(err.Error(), "next: key is not exist")
}

func TestSource_Teardown(t *testing.T) {
	is := is.New(t)

	ctrl := gomock.NewController(t)

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().Stop().Return(nil)

	s := Source{
		iterator: it,
	}

	err := s.Teardown(context.Background())
	is.NoErr(err)
}

func TestSource_Teardown_fail(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().Stop().Return(errors.New("some error"))

	s := Source{
		iterator: it,
	}

	err := s.Teardown(context.Background())
	is.Equal(err.Error(), "stop iterator: some error")
}

// racyIterator reads and writes shared state in HasNext and Stop, so the race
// detector reports any overlap of the two.
type racyIterator struct{ state int }

func (r *racyIterator) HasNext(context.Context) (bool, error) {
	r.state++
	time.Sleep(50 * time.Microsecond)

	return false, nil
}

func (r *racyIterator) Next(context.Context) (opencdc.Record, error) {
	return opencdc.Record{}, nil
}

func (r *racyIterator) Stop() error {
	r.state = -1

	return nil
}

// TestTeardownRacesRead: SDK v0.18.1 does not wait for its read goroutine
// before it calls Teardown, so Read and Teardown overlap. Teardown must not
// stop the iterator under a Read in progress. Run with -race.
func TestTeardownRacesRead(t *testing.T) {
	for range 200 {
		s := &Source{iterator: &racyIterator{}}

		done := make(chan struct{})
		go func() {
			defer close(done)

			for range 50 {
				_, _ = s.Read(context.Background())
			}
		}()

		if err := s.Teardown(context.Background()); err != nil {
			t.Fatal(err)
		}

		<-done
	}
}

func TestRead_NotOpen(t *testing.T) {
	is := is.New(t)

	_, err := (&Source{}).Read(context.Background())
	is.True(errors.Is(err, errNotOpen))
}
