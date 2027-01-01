// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

type columnChunkStatsStub struct {
	set           bool
	stats         metadata.TypedStatistics
	statsSetErr   error
	statisticsErr error
}

func (s *columnChunkStatsStub) StatsSet() (bool, error) {
	return s.set, s.statsSetErr
}

func (s *columnChunkStatsStub) Statistics() (metadata.TypedStatistics, error) {
	return s.stats, s.statisticsErr
}

func TestReadColumnStatsReturnsStatsSetError(t *testing.T) {
	wantErr := errors.New("malformed statistics")
	reader := &columnChunkStatsStub{statsSetErr: wantErr}

	stats, set, err := readColumnStats(reader)

	require.ErrorIs(t, err, wantErr)
	require.False(t, set)
	require.Nil(t, stats)
}

func TestReadColumnStatsReturnsStatisticsError(t *testing.T) {
	wantErr := errors.New("statistics could not be decoded")
	reader := &columnChunkStatsStub{set: true, statisticsErr: wantErr}

	stats, set, err := readColumnStats(reader)

	require.ErrorIs(t, err, wantErr)
	require.True(t, set)
	require.Nil(t, stats)
}

func twoRowParquet(t *testing.T) string {
	t.Helper()
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt64Node("x", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	writer := file.NewParquetWriter(&buf, root)
	rg, err := writer.AppendRowGroupChecked()
	require.NoError(t, err)
	column, err := rg.NextColumn()
	require.NoError(t, err)
	_, err = column.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, column.Close())
	require.NoError(t, rg.Close())
	require.NoError(t, writer.Close())

	path := filepath.Join(t.TempDir(), "input.parquet")
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0600))
	return path
}

type failingOutput struct {
	writeErr error
	closeErr error
	writes   int
	closed   bool
}

func (w *failingOutput) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == 1 && w.writeErr != nil {
		return 0, w.writeErr
	}
	return len(p), nil
}

func (w *failingOutput) Close() error {
	w.closed = true
	return w.closeErr
}

func TestOutputErrors(t *testing.T) {
	input := twoRowParquet(t)
	writeErr := errors.New("storage write failed")
	closeErr := errors.New("storage close failed")

	t.Run("write", func(t *testing.T) {
		out := &failingOutput{writeErr: writeErr}
		var stderr bytes.Buffer
		require.Equal(t, 1, run([]string{"--no-memory-map", "--no-metadata", "--json", input}, out, &stderr, nil))
		require.Contains(t, stderr.String(), "write: "+writeErr.Error())
		require.Equal(t, 1, out.writes)
		require.False(t, out.closed)
	})

	for _, tc := range []struct {
		name     string
		writeErr error
		want     string
	}{
		{"flush", writeErr, "flush: " + writeErr.Error()},
		{"close", nil, "close: " + closeErr.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := &failingOutput{writeErr: tc.writeErr, closeErr: closeErr}
			var stderr bytes.Buffer
			status := run([]string{"--no-memory-map", "--no-metadata", "--json", "--output=export.json", input}, io.Discard, &stderr,
				func(string) (io.WriteCloser, error) { return out, nil })
			require.Equal(t, 1, status)
			require.Contains(t, stderr.String(), "export.json")
			require.Contains(t, stderr.String(), tc.want)
			if tc.writeErr != nil {
				require.NotContains(t, stderr.String(), closeErr.Error())
			}
			require.Equal(t, 1, out.writes)
			require.True(t, out.closed)
		})
	}
}

func TestExportOutput(t *testing.T) {
	input := twoRowParquet(t)
	for _, tc := range []struct {
		name string
		flag string
		want string
	}{
		{"json", "--json", "[\n  {\n    \"x\": 1\n  },\n  {\n    \"x\": 2\n  }\n]\n"},
		{"csv", "--csv", "\"x\"\n1\n2\n\n"},
		{"text", "", "x                 |\n1                 |\n2                 |\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"--no-memory-map", "--no-metadata"}
			if tc.flag != "" {
				args = append(args, tc.flag)
			}
			var stdout, stderr bytes.Buffer
			require.Zero(t, run(append(args, input), &stdout, &stderr, nil), stderr.String())
			require.Equal(t, tc.want, stdout.String())
			path := filepath.Join(t.TempDir(), "export")
			stdout.Reset()
			require.Zero(t, run(append(args, "--output="+path, input), &stdout, &stderr,
				func(path string) (io.WriteCloser, error) { return os.Create(path) }), stderr.String())
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(data))
			require.Empty(t, stdout.String())
			require.Empty(t, stderr.String())
		})
	}
}
