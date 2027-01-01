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
	"encoding/csv"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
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

func TestFileFraming(t *testing.T) {
	if os.Getenv("PARQUET_READER_FRAMING_HELPER") == "1" {
		os.Args = append([]string{os.Args[0]}, os.Args[3:]...)
		main()
		os.Exit(0)
	}

	for _, tc := range []struct {
		name      string
		groups    [][]int64
		projected bool
	}{
		{"multiple", [][]int64{{1}, {2}}, false},
		{"empty-group-projected", [][]int64{{}, {1}, {}, {2}, {}}, true},
		{"single", [][]int64{{1, 2}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "groups.parquet")
			schema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64},
				{Name: "note", Type: arrow.BinaryTypes.String},
			}, nil)
			builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			defer builder.Release()
			out, err := os.Create(path)
			require.NoError(t, err)
			writer, err := pqarrow.NewFileWriter(schema, out, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
			require.NoError(t, err)
			for _, group := range tc.groups {
				for _, id := range group {
					builder.Field(0).(*array.Int64Builder).Append(id)
					builder.Field(1).(*array.StringBuilder).Append(map[int64]string{1: "hi", 2: "bye"}[id])
				}
				record := builder.NewRecordBatch()
				err := writer.Write(record)
				record.Release()
				require.NoError(t, err)
			}
			require.NoError(t, writer.Close())
			rdr, err := file.OpenParquetFile(path, false)
			require.NoError(t, err)
			require.Equal(t, len(tc.groups), rdr.NumRowGroups())
			for i, group := range tc.groups {
				require.EqualValues(t, len(group), rdr.RowGroup(i).NumRows())
			}
			require.NoError(t, rdr.Close())

			for _, format := range []string{"json", "csv"} {
				t.Run(format, func(t *testing.T) {
					args := []string{"-test.run=^TestFileFraming$", "--", "--no-metadata", "--no-memory-map", "--" + format}
					if tc.projected {
						args = append(args, "--columns=1,0")
					}
					run := func(args []string) []byte {
						cmd := exec.Command(os.Args[0], append(args, path)...)
						cmd.Env = append(os.Environ(), "PARQUET_READER_FRAMING_HELPER=1")
						var stderr bytes.Buffer
						cmd.Stderr = &stderr
						data, err := cmd.Output()
						require.NoError(t, err, stderr.String())
						return data
					}
					data := run(args)
					outputPath := filepath.Join(t.TempDir(), "output")
					require.Empty(t, run(append(args, "--output="+outputPath)))
					output, err := os.ReadFile(outputPath)
					require.NoError(t, err)
					require.Equal(t, data, output)

					if format == "json" {
						require.JSONEq(t, `[{"id":1,"note":"hi"},{"id":2,"note":"bye"}]`, string(data))
						if tc.projected {
							require.Less(t, strings.Index(string(data), `"note"`), strings.Index(string(data), `"id"`))
						}
					} else {
						records, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
						require.NoError(t, err)
						expected := [][]string{{"id", "note"}, {"1", "hi"}, {"2", "bye"}}
						if tc.projected {
							expected = [][]string{{"note", "id"}, {"hi", "1"}, {"bye", "2"}}
						}
						require.Equal(t, expected, records)
						require.NotContains(t, strings.TrimSpace(string(data)), "\n\n")
					}
				})
			}
		})
	}
}
