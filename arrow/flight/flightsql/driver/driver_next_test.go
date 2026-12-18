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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package driver

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestRowsNextDrainsBufferedRecordsBeforeStreamError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	makeRecord := func(v int64) arrow.RecordBatch {
		b := array.NewInt64Builder(mem)
		defer b.Release()
		b.Append(v)
		arr := b.NewArray()
		defer arr.Release()
		return array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	}

	rows := &Rows{recordChan: make(chan arrow.RecordBatch, 2)}
	rows.recordChan <- makeRecord(1)
	rows.recordChan <- makeRecord(2)
	rows.setStreamError(errors.New("stream failed"))
	close(rows.recordChan)

	dest := make([]driver.Value, 1)
	require.NoError(t, rows.Next(dest))
	assert.Equal(t, int64(1), dest[0])
	require.NoError(t, rows.Next(dest))
	assert.Equal(t, int64(2), dest[0])
	require.EqualError(t, rows.Next(dest), "stream failed")
}

// endlessServer sends records until the client goes away.
type endlessServer struct {
	flightsql.BaseServer
}

func (*endlessServer) DoGetStatement(ctx context.Context, _ flightsql.StatementQueryTicket) (*arrow.Schema, <-chan flight.StreamChunk, error) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
	chunks := make(chan flight.StreamChunk)
	go func() {
		defer close(chunks)
		for {
			b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			b.Field(0).(*array.Int64Builder).Append(1)
			select {
			case chunks <- flight.StreamChunk{Data: b.NewRecordBatch()}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return schema, chunks, nil
}

func TestRowsNextReportsCancelledContext(t *testing.T) {
	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(&endlessServer{}))
	require.NoError(t, server.Init("localhost:0"))
	go server.Serve()
	defer server.Shutdown()

	client, err := flightsql.NewClient(server.Addr().String(), nil, nil, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer client.Close()
	ticket, err := flightsql.CreateStatementQueryTicket([]byte("query"))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows := newRows()
	go rows.streamRecordset(ctx, client, []*flight.FlightEndpoint{{Ticket: &flight.Ticket{Ticket: ticket}}})
	<-rows.initializedChan

	// Cancel while the stream waits for room in the channel.
	require.Eventually(t, func() bool { return len(rows.recordChan) == cap(rows.recordChan) }, 5*time.Second, time.Millisecond)
	cancel()

	dest := make([]driver.Value, 1)
	for err == nil {
		err = rows.Next(dest)
	}
	require.ErrorContains(t, err, "context canceled")
}
