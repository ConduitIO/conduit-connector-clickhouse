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

// Package test holds helpers shared by the connector's tests.
package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	commonscfg "github.com/conduitio/conduit-commons/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// URLEnv names the environment variable with the URL of a real ClickHouse
// server for the tests that need one. CI sets it to the service container;
// locally `make test` starts one with docker compose.
const URLEnv = "CLICKHOUSE_URL"

// SkipEnv set to 1 skips the tests that need a real server, explicitly, for
// example on a machine without Docker.
const SkipEnv = "CLICKHOUSE_SKIP_REAL"

// URL returns the URL of the real ClickHouse server the tests run against.
// The test fails when CLICKHOUSE_URL is not set: a test that needs a real
// server must not pass silently by skipping.
func URL(t testing.TB) string {
	t.Helper()
	url := os.Getenv(URLEnv)
	if url == "" {
		if os.Getenv(SkipEnv) == "1" {
			t.Skipf("%s=1: skipping test against a real ClickHouse server", SkipEnv)
		}
		t.Fatalf("%s is not set: these tests need a real ClickHouse server (run `make up` or set %s=1 to skip)",
			URLEnv, SkipEnv)
	}

	return url
}

// Specification parses the connector.yaml at the module root, so tests in
// sub-packages parse configurations with the parameters, defaults and
// validations Conduit uses, without importing the root package.
func Specification() (sdk.Specification, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return sdk.Specification{}, fmt.Errorf("locate test helpers")
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "connector.yaml"))
	if err != nil {
		return sdk.Specification{}, fmt.Errorf("read connector.yaml: %w", err)
	}
	spec, err := sdk.ParseYAMLSpecification(context.Background(), string(raw), "")
	if err != nil {
		return sdk.Specification{}, fmt.Errorf("parse connector.yaml: %w", err)
	}

	return spec, nil
}

// ConfigureSource parses cfg into the source's configuration the way the SDK
// does when Conduit calls Configure.
func ConfigureSource(ctx context.Context, src sdk.Source, cfg commonscfg.Config) error {
	spec, err := Specification()
	if err != nil {
		return err
	}

	return sdk.Util.ParseConfig(ctx, withoutSchemaExtraction(cfg),
		src.Config(), spec.SourceParams)
}

// ConfigureDestination parses cfg into the destination's configuration the
// way the SDK does when Conduit calls Configure.
func ConfigureDestination(ctx context.Context, dst sdk.Destination, cfg commonscfg.Config) error {
	spec, err := Specification()
	if err != nil {
		return err
	}

	return sdk.Util.ParseConfig(ctx, withoutSchemaExtraction(cfg),
		dst.Config(), spec.DestinationParams)
}

// withoutSchemaExtraction returns cfg with the SDK schema extraction switches
// for key and payload set to false unless the test set them. Unit-level tests compare
// records as the connector built them; the middleware would re-encode keys
// and payloads with a schema.
func withoutSchemaExtraction(cfg commonscfg.Config) commonscfg.Config {
	keys := []string{"sdk.schema.extract.key.enabled", "sdk.schema.extract.payload.enabled"}

	out := make(commonscfg.Config, len(cfg)+len(keys))
	for k, v := range cfg {
		out[k] = v
	}
	for _, k := range keys {
		if _, ok := out[k]; !ok {
			out[k] = "false"
		}
	}

	return out
}
