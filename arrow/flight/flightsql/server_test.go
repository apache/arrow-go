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

package flightsql_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	pb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/session"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

var dialOpts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}

type testServer struct {
	flightsql.BaseServer
}

func (*testServer) GetFlightInfoStatement(ctx context.Context, q flightsql.StatementQuery, fd *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	ticket, err := flightsql.CreateStatementQueryTicket([]byte(q.GetQuery()))
	if err != nil {
		return nil, err
	}
	return &flight.FlightInfo{
		FlightDescriptor: fd,
		Endpoint: []*flight.FlightEndpoint{{
			Ticket: &flight.Ticket{Ticket: ticket},
		}},
	}, nil
}

func (*testServer) PollFlightInfo(ctx context.Context, fd *flight.FlightDescriptor) (*flight.PollInfo, error) {
	return &flight.PollInfo{
		Info: &flight.FlightInfo{
			FlightDescriptor: fd,
			Endpoint: []*flight.FlightEndpoint{{
				Ticket: &flight.Ticket{Ticket: []byte{}},
			}, {
				Ticket: &flight.Ticket{Ticket: []byte{}},
			}},
		},
		FlightDescriptor: nil,
	}, nil
}

func (*testServer) PollFlightInfoStatement(ctx context.Context, q flightsql.StatementQuery, fd *flight.FlightDescriptor) (*flight.PollInfo, error) {
	ticket, err := flightsql.CreateStatementQueryTicket([]byte(q.GetQuery()))
	if err != nil {
		return nil, err
	}
	return &flight.PollInfo{
		Info: &flight.FlightInfo{
			FlightDescriptor: fd,
			Endpoint: []*flight.FlightEndpoint{{
				Ticket: &flight.Ticket{Ticket: ticket},
			}},
		},
		FlightDescriptor: &flight.FlightDescriptor{Cmd: []byte{}},
	}, nil
}

func (*testServer) DoGetStatement(ctx context.Context, ticket flightsql.StatementQueryTicket) (sc *arrow.Schema, cc <-chan flight.StreamChunk, err error) {
	handle := string(ticket.GetStatementHandle())
	switch handle {
	case "1":
		b := array.NewInt16Builder(memory.DefaultAllocator)
		sc = arrow.NewSchema([]arrow.Field{{
			Name:     "t1",
			Type:     b.Type(),
			Nullable: true,
		}}, nil)
		b.AppendNull()
		c := make(chan flight.StreamChunk, 2)
		c <- flight.StreamChunk{
			Data: array.NewRecordBatch(sc, []arrow.Array{b.NewArray()}, 1),
		}
		b.Append(1)
		c <- flight.StreamChunk{
			Data: array.NewRecordBatch(sc, []arrow.Array{b.NewArray()}, 1),
		}
		close(c)
		cc = c
	case "2":
		b := array.NewInt16Builder(memory.DefaultAllocator)
		sc = arrow.NewSchema([]arrow.Field{{
			Name:     "t1",
			Type:     b.Type(),
			Nullable: true,
		}}, nil)
		b.Append(2)
		c := make(chan flight.StreamChunk, 2)
		c <- flight.StreamChunk{
			Data: array.NewRecordBatch(sc, []arrow.Array{b.NewArray()}, 1),
		}
		c <- flight.StreamChunk{
			Err: status.Error(codes.Internal, "test error"),
		}
		close(c)
		cc = c
	default:
		err = fmt.Errorf("unknown statement handle: %s", handle)
	}
	return
}

func (*testServer) CreatePreparedStatement(ctx context.Context, req flightsql.ActionCreatePreparedStatementRequest) (result flightsql.ActionCreatePreparedStatementResult, err error) {
	query := req.GetQuery()
	result.Handle = []byte(query)
	switch query {
	case "prepared query":
		isUpdate := false
		result.IsUpdate = &isUpdate
	case "prepared update":
		isUpdate := true
		result.IsUpdate = &isUpdate
	case "prepared no hint":
	default:
		err = fmt.Errorf("unknown query: %s", query)
	}
	return
}

func (*testServer) CreatePreparedSubstraitPlan(ctx context.Context, req flightsql.ActionCreatePreparedSubstraitPlanRequest) (result flightsql.ActionCreatePreparedStatementResult, err error) {
	plan := string(req.GetPlan().Plan)
	result.Handle = req.GetPlan().Plan
	switch plan {
	case "substrait query plan":
		isUpdate := false
		result.IsUpdate = &isUpdate
	case "substrait update plan":
		isUpdate := true
		result.IsUpdate = &isUpdate
	case "substrait no hint plan":
	default:
		err = fmt.Errorf("unknown substrait plan: %s", plan)
	}
	return
}

func (*testServer) GetFlightInfoPreparedStatement(ctx context.Context, q flightsql.PreparedStatementQuery, fd *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	return &flight.FlightInfo{
		FlightDescriptor: fd,
		Endpoint: []*flight.FlightEndpoint{{
			Ticket: &flight.Ticket{Ticket: fd.Cmd},
		}},
	}, nil
}

func (*testServer) DoGetPreparedStatement(ctx context.Context, q flightsql.PreparedStatementQuery) (sc *arrow.Schema, cc <-chan flight.StreamChunk, err error) {
	handle := string(q.GetPreparedStatementHandle())
	switch handle {
	case "prepared query":
		b := array.NewInt16Builder(memory.DefaultAllocator)
		sc = arrow.NewSchema([]arrow.Field{{
			Name:     "t1",
			Type:     b.Type(),
			Nullable: true,
		}}, nil)
		b.AppendNull()
		c := make(chan flight.StreamChunk, 2)
		c <- flight.StreamChunk{
			Data: array.NewRecordBatch(sc, []arrow.Array{b.NewArray()}, 1),
		}
		b.Append(1)
		c <- flight.StreamChunk{
			Data: array.NewRecordBatch(sc, []arrow.Array{b.NewArray()}, 1),
		}
		close(c)
		cc = c
	default:
		err = fmt.Errorf("unknown prepared statement handle: %s", handle)
	}
	return
}

func (*testServer) ClosePreparedStatement(ctx context.Context, req flightsql.ActionClosePreparedStatementRequest) error {
	return nil
}

func (*testServer) DoPutPreparedStatementUpdate(ctx context.Context, cmd flightsql.PreparedStatementUpdate, rdr flight.MessageReader) (int64, error) {
	handle := string(cmd.GetPreparedStatementHandle())
	switch handle {
	case "prepared update":
		// Simulates executing a DML query
		// that affects 2 rows
		return 2, nil
	default:
		return 0, fmt.Errorf("unknown prepared statement handle: %s", handle)
	}
}

func (*testServer) SetSessionOptions(ctx context.Context, req *flight.SetSessionOptionsRequest) (*flight.SetSessionOptionsResult, error) {
	session, err := session.GetSessionFromContext(ctx)
	if err != nil {
		return nil, err
	}

	errors := make(map[string]*flight.SetSessionOptionsResultError)
	for key, val := range req.GetSessionOptions() {
		if key == "lol_invalid" {
			errors[key] = &flight.SetSessionOptionsResultError{Value: flight.SetSessionOptionsResultErrorInvalidName}
			continue
		}
		if val.GetStringValue() == "lol_invalid" {
			errors[key] = &flight.SetSessionOptionsResultError{Value: flight.SetSessionOptionsResultErrorInvalidValue}
			continue
		}

		session.SetSessionOption(key, val)
	}

	return &flight.SetSessionOptionsResult{Errors: errors}, nil
}

func (*testServer) GetSessionOptions(ctx context.Context, req *flight.GetSessionOptionsRequest) (*flight.GetSessionOptionsResult, error) {
	session, err := session.GetSessionFromContext(ctx)
	if err != nil {
		return nil, err
	}

	return &flight.GetSessionOptionsResult{SessionOptions: session.GetSessionOptions()}, nil
}

func (*testServer) CloseSession(ctx context.Context, req *flight.CloseSessionRequest) (*flight.CloseSessionResult, error) {
	session, err := session.GetSessionFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if err = session.Close(); err != nil {
		return nil, err
	}

	return &flight.CloseSessionResult{Status: flight.CloseSessionResultClosed}, nil
}

func (*testServer) DoPutCommandStatementIngest(ctx context.Context, cmd flightsql.StatementIngest, rdr flight.MessageReader) (int64, error) {
	var maxRows int64 = 50
	var nRows int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		if nRows+rec.NumRows() > maxRows {
			return nRows, fmt.Errorf("ingested rows exceeded maximum of %d", maxRows)
		}
		nRows += rec.NumRows()
	}
	return nRows, nil
}

type FlightSqlServerSuite struct {
	suite.Suite

	s  flight.Server
	cl *flightsql.Client
}

func (s *FlightSqlServerSuite) SetupSuite() {
	s.s = flight.NewServerWithMiddleware(nil)
	srv := flightsql.NewFlightServer(&testServer{})
	s.s.RegisterFlightService(srv)
	s.s.Init("localhost:0")

	go s.s.Serve()
}

func (s *FlightSqlServerSuite) TearDownSuite() {
	s.s.Shutdown()
}

func (s *FlightSqlServerSuite) SetupTest() {
	cl, err := flightsql.NewClient(s.s.Addr().String(), nil, nil, dialOpts...)
	s.Require().NoError(err)
	s.cl = cl

	checked := memory.NewCheckedAllocator(s.cl.Alloc)
	s.cl.Alloc = checked
}

func (s *FlightSqlServerSuite) TearDownTest() {
	checked, ok := s.cl.Alloc.(*memory.CheckedAllocator)
	s.Require().True(ok)
	checked.AssertSize(s.T(), 0)

	s.Require().NoError(s.cl.Close())
	s.cl = nil
}

func (s *FlightSqlServerSuite) TestExecute() {
	fi, err := s.cl.Execute(context.TODO(), "1")
	s.Require().NoError(err)
	ep := fi.GetEndpoint()
	s.Require().Len(ep, 1)
	fr, err := s.cl.DoGet(context.TODO(), ep[0].GetTicket())
	s.Require().NoError(err)
	var recs []arrow.RecordBatch
	for fr.Next() {
		rec := fr.RecordBatch()
		rec.Retain()
		defer rec.Release()
		recs = append(recs, rec)
	}
	s.Require().NoError(fr.Err())
	tbl := array.NewTableFromRecords(fr.Schema(), recs)
	defer tbl.Release()
	s.Assert().Equal(int64(2), tbl.NumRows())
	s.Assert().Equal(int64(1), tbl.NumCols())
	col := tbl.Column(0)
	s.Assert().Equal("t1", col.Name())
	s.Assert().Equal(2, col.Len())
	s.Assert().Equal(1, col.NullN())
	s.Assert().Equal(arrow.INT16, col.DataType().ID())
	var n int
	for _, arr := range col.Data().Chunks() {
		data := array.NewInt16Data(arr.Data())
		defer data.Release()
		for i := 0; i < data.Len(); i++ {
			switch n {
			case 0:
				s.True(data.IsNull(i))
			case 1:
				s.False(data.IsNull(i))
				s.Assert().Equal(int16(1), data.Value(i))
			}
			n++
		}
	}
}

func (s *FlightSqlServerSuite) TestExecuteChunkError() {
	fi, err := s.cl.Execute(context.TODO(), "2")
	s.Require().NoError(err)
	ep := fi.GetEndpoint()
	s.Require().Len(ep, 1)
	fr, err := s.cl.DoGet(context.TODO(), ep[0].GetTicket())
	s.Require().NoError(err)
	for fr.Next() {
	}
	err = fr.Err()
	if s.Assert().Error(err) {
		st := status.Convert(err)
		s.Assert().Equal(codes.Internal, st.Code())
		s.Assert().Equal("test error", st.Message())
	}
}

func (s *FlightSqlServerSuite) TestExecutePreparedStatementQuery() {
	prep, err := s.cl.Prepare(context.TODO(), "prepared query")
	s.Require().NoError(err)
	defer prep.Close(context.TODO())

	val, ok := prep.IsUpdate()
	s.Require().True(ok)
	s.Require().False(val)

	fi, err := prep.Execute(context.TODO())
	s.Require().NoError(err)
	ep := fi.GetEndpoint()
	s.Require().Len(ep, 1)
	fr, err := s.cl.DoGet(context.TODO(), ep[0].GetTicket())
	s.Require().NoError(err)
	var recs []arrow.RecordBatch
	for fr.Next() {
		rec := fr.RecordBatch()
		rec.Retain()
		defer rec.Release()
		recs = append(recs, rec)
	}
	s.Require().NoError(fr.Err())
	tbl := array.NewTableFromRecords(fr.Schema(), recs)
	defer tbl.Release()
	s.Assert().Equal(int64(2), tbl.NumRows())
	s.Assert().Equal(int64(1), tbl.NumCols())
	col := tbl.Column(0)
	s.Assert().Equal("t1", col.Name())
	s.Assert().Equal(2, col.Len())
	s.Assert().Equal(1, col.NullN())
	s.Assert().Equal(arrow.INT16, col.DataType().ID())
	var n int
	for _, arr := range col.Data().Chunks() {
		data := array.NewInt16Data(arr.Data())
		defer data.Release()
		for i := 0; i < data.Len(); i++ {
			switch n {
			case 0:
				s.True(data.IsNull(i))
			case 1:
				s.False(data.IsNull(i))
				s.Assert().Equal(int16(1), data.Value(i))
			}
			n++
		}
	}
}

func (s *FlightSqlServerSuite) TestExecutePreparedStatementNoHint() {
	prep, err := s.cl.Prepare(context.TODO(), "prepared no hint")
	s.Require().NoError(err)
	defer prep.Close(context.TODO())

	_, ok := prep.IsUpdate()
	s.Require().False(ok)
}

func (s *FlightSqlServerSuite) TestExecutePreparedStatementUpdate() {
	prep, err := s.cl.Prepare(context.TODO(), "prepared update")
	s.Require().NoError(err)
	defer prep.Close(context.TODO())

	val, ok := prep.IsUpdate()
	s.Require().True(ok)
	s.Require().True(val)

	nrecords, err := prep.ExecuteUpdate(context.TODO())
	s.Require().NoError(err)
	s.Assert().Equal(int64(2), nrecords)
}

func (s *FlightSqlServerSuite) TestExecutePreparedSubstraitQuery() {
	prep, err := s.cl.PrepareSubstrait(context.TODO(), flightsql.SubstraitPlan{Plan: []byte("substrait query plan")})
	s.Require().NoError(err)
	defer prep.Close(context.TODO())

	val, ok := prep.IsUpdate()
	s.Require().True(ok)
	s.Require().False(val)
}

func (s *FlightSqlServerSuite) TestExecutePreparedSubstraitUpdate() {
	prep, err := s.cl.PrepareSubstrait(context.TODO(), flightsql.SubstraitPlan{Plan: []byte("substrait update plan")})
	s.Require().NoError(err)
	defer prep.Close(context.TODO())

	val, ok := prep.IsUpdate()
	s.Require().True(ok)
	s.Require().True(val)
}

func (s *FlightSqlServerSuite) TestExecutePreparedSubstraitNoHint() {
	prep, err := s.cl.PrepareSubstrait(context.TODO(), flightsql.SubstraitPlan{Plan: []byte("substrait no hint plan")})
	s.Require().NoError(err)
	defer prep.Close(context.TODO())

	_, ok := prep.IsUpdate()
	s.Require().False(ok)
}

func (s *FlightSqlServerSuite) TestExecutePoll() {
	poll, err := s.cl.ExecutePoll(context.TODO(), "1", nil)
	s.NoError(err)
	s.NotNil(poll)
	s.NotNil(poll.GetFlightDescriptor())
	s.Len(poll.GetInfo().Endpoint, 1)

	poll, err = s.cl.ExecutePoll(context.TODO(), "1", poll.GetFlightDescriptor())
	s.NoError(err)
	s.NotNil(poll)
	s.Nil(poll.GetFlightDescriptor())
	s.Len(poll.GetInfo().Endpoint, 2)
}

func (s *FlightSqlServerSuite) TestExecuteIngestNil() {
	// Ingest with nil options errors, but does not panic
	nRecords, err := s.cl.ExecuteIngest(context.TODO(), nil, nil)
	s.Error(err)
	s.Equal(int64(0), nRecords)
}

func (s *FlightSqlServerSuite) TestExecuteIngestInvalid() {
	reclist := []arrow.RecordBatch{}
	rdr, err := array.NewRecordReader(arrow.NewSchema([]arrow.Field{}, nil), reclist)
	s.NoError(err)
	defer rdr.Release()

	// Cannot execute ingest without specifying required options
	nRecords, err := s.cl.ExecuteIngest(context.TODO(), rdr, &flightsql.ExecuteIngestOpts{})
	s.Error(err)
	s.Equal(int64(0), nRecords)
}

func (s *FlightSqlServerSuite) TestExecuteIngest() {
	nRecords := 3
	nRowsPerRecord := 5
	reclist := generateRecords(s.cl.Alloc, nRecords, nRowsPerRecord)
	for _, rec := range reclist {
		defer rec.Release()
	}

	rdr, err := array.NewRecordReader(reclist[0].Schema(), reclist)
	s.NoError(err)
	defer rdr.Release()

	nRowsIngested, err := s.cl.ExecuteIngest(
		context.TODO(),
		rdr,
		&flightsql.ExecuteIngestOpts{
			TableDefinitionOptions: &flightsql.TableDefinitionOptions{
				IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
				IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionReplace,
			},
			Table: "test_table",
		},
	)
	s.NoError(err)

	nRowsExpected := int64(nRecords * nRowsPerRecord)
	s.Equal(nRowsExpected, nRowsIngested)
}

func (s *FlightSqlServerSuite) TestExecuteIngestEmptyReader() {
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}},
		nil,
	)
	rdr, err := array.NewRecordReader(schema, nil)
	s.Require().NoError(err)
	defer rdr.Release()

	nRowsIngested, err := s.cl.ExecuteIngest(
		context.TODO(),
		rdr,
		&flightsql.ExecuteIngestOpts{
			TableDefinitionOptions: &flightsql.TableDefinitionOptions{
				IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
				IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionReplace,
			},
			Table: "empty_test_table",
		},
	)
	s.NoError(err)
	s.Zero(nRowsIngested)
}

func (s *FlightSqlServerSuite) TestExecuteIngestWithServerError() {
	nRecords := 11 // intentionally exceed maximum number of rows the server can ingest
	nRowsPerRecord := 5
	reclist := generateRecords(s.cl.Alloc, nRecords, nRowsPerRecord)
	for _, rec := range reclist {
		defer rec.Release()
	}

	rdr, err := array.NewRecordReader(reclist[0].Schema(), reclist)
	s.NoError(err)
	defer rdr.Release()

	nRowsIngested, err := s.cl.ExecuteIngest(
		context.TODO(),
		rdr,
		&flightsql.ExecuteIngestOpts{
			TableDefinitionOptions: &flightsql.TableDefinitionOptions{
				IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
				IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionReplace,
			},
			Table: "test_table",
		},
	)
	s.Error(err)
	s.ErrorContains(err, "ingested rows exceeded maximum")

	nRowsExpected := int64(50) // max rows the server can ingest
	s.Equal(nRowsExpected, nRowsIngested)
}

func generateRecords(alloc memory.Allocator, nRecords, nRowsPerRecord int) []arrow.RecordBatch {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "one", Type: arrow.FixedWidthTypes.Boolean},
			{Name: "two", Type: arrow.BinaryTypes.String},
			{Name: "three", Type: arrow.PrimitiveTypes.Int64},
		},
		nil,
	)

	bldr := array.NewRecordBuilder(alloc, schema)
	defer bldr.Release()

	var val int
	reclist := make([]arrow.RecordBatch, nRecords)
	for i := 0; i < nRecords; i++ {
		for j := 0; j < nRowsPerRecord; j++ {
			bldr.Field(0).(*array.BooleanBuilder).Append(val%2 == 0)
			bldr.Field(1).(*array.StringBuilder).Append(fmt.Sprint(val))
			bldr.Field(2).(*array.Int64Builder).Append(int64(val))
			val++
		}
		reclist[i] = bldr.NewRecordBatch()
	}
	return reclist
}

type UnimplementedFlightSqlServerSuite struct {
	suite.Suite

	s  flight.Server
	cl *flightsql.Client
}

func (s *UnimplementedFlightSqlServerSuite) SetupSuite() {
	s.s = flight.NewServerWithMiddleware(nil)
	srv := flightsql.NewFlightServer(&flightsql.BaseServer{})
	s.s.RegisterFlightService(srv)
	s.s.Init("localhost:0")

	go s.s.Serve()
}

func (s *UnimplementedFlightSqlServerSuite) SetupTest() {
	cl, err := flightsql.NewClient(s.s.Addr().String(), nil, nil, dialOpts...)
	s.Require().NoError(err)
	s.cl = cl
}

func (s *UnimplementedFlightSqlServerSuite) TearDownTest() {
	s.Require().NoError(s.cl.Close())
	s.cl = nil
}

func (s *UnimplementedFlightSqlServerSuite) TearDownSuite() {
	s.s.Shutdown()
}

// the following test functions verify that the default base server will
// correctly route requests to the appropriate interface methods based on
// the descriptor types for DoPut/DoGet/DoAction

func (s *UnimplementedFlightSqlServerSuite) TestExecute() {
	info, err := s.cl.Execute(context.TODO(), "SELECT * FROM IRRELEVANT")
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoStatement not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetTables() {
	info, err := s.cl.GetTables(context.TODO(), &flightsql.GetTablesOpts{})
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoTables not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetTableTypes() {
	info, err := s.cl.GetTableTypes(context.TODO())
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoTableTypes not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetPrimaryKeys() {
	info, err := s.cl.GetPrimaryKeys(context.TODO(), flightsql.TableRef{})
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoPrimaryKeys not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetExportedKeys() {
	info, err := s.cl.GetExportedKeys(context.TODO(), flightsql.TableRef{})
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoExportedKeys not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetImportedKeys() {
	info, err := s.cl.GetImportedKeys(context.TODO(), flightsql.TableRef{})
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoImportedKeys not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetCrossReference() {
	info, err := s.cl.GetCrossReference(context.TODO(), flightsql.TableRef{}, flightsql.TableRef{})
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoCrossReference not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetCatalogs() {
	info, err := s.cl.GetCatalogs(context.TODO())
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoCatalogs not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetDBSchemas() {
	info, err := s.cl.GetDBSchemas(context.TODO(), &flightsql.GetDBSchemasOpts{})
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoSchemas not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestGetTypeInfo() {
	info, err := s.cl.GetXdbcTypeInfo(context.TODO(), nil)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal(st.Message(), "GetFlightInfoXdbcTypeInfo not implemented")
	s.Nil(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestPoll() {
	poll, err := s.cl.ExecutePoll(context.TODO(), "", nil)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("PollFlightInfoStatement not implemented", st.Message())
	s.Nil(poll)

	poll, err = s.cl.ExecuteSubstraitPoll(context.TODO(), flightsql.SubstraitPlan{}, nil)
	st, ok = status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("PollFlightInfoSubstraitPlan not implemented", st.Message())
	s.Nil(poll)
}

func getTicket(cmd proto.Message) *flight.Ticket {
	var anycmd anypb.Any
	anycmd.MarshalFrom(cmd)

	data, _ := proto.Marshal(&anycmd)
	return &flight.Ticket{
		Ticket: data,
	}
}

func (s *UnimplementedFlightSqlServerSuite) TestDoGet() {
	tests := []struct {
		name   string
		ticket proto.Message
	}{
		{"DoGetStatement", &pb.TicketStatementQuery{}},
		{"DoGetPreparedStatement", &pb.CommandPreparedStatementQuery{}},
		{"DoGetCatalogs", &pb.CommandGetCatalogs{}},
		{"DoGetDBSchemas", &pb.CommandGetDbSchemas{}},
		{"DoGetTables", &pb.CommandGetTables{}},
		{"DoGetTableTypes", &pb.CommandGetTableTypes{}},
		{"DoGetXdbcTypeInfo", &pb.CommandGetXdbcTypeInfo{}},
		{"DoGetPrimaryKeys", &pb.CommandGetPrimaryKeys{}},
		{"DoGetExportedKeys", &pb.CommandGetExportedKeys{}},
		{"DoGetImportedKeys", &pb.CommandGetImportedKeys{}},
		{"DoGetCrossReference", &pb.CommandGetCrossReference{}},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			rdr, err := s.cl.DoGet(context.TODO(), getTicket(tt.ticket))
			s.Nil(rdr)
			s.True(strings.HasSuffix(err.Error(), tt.name+" not implemented"), err.Error())
		})
	}
}

func (s *UnimplementedFlightSqlServerSuite) TestExecuteIngest() {
	nRecords := 3
	nRowsPerRecord := 5
	reclist := generateRecords(s.cl.Alloc, nRecords, nRowsPerRecord)
	for _, rec := range reclist {
		defer rec.Release()
	}

	rdr, err := array.NewRecordReader(reclist[0].Schema(), reclist)
	s.NoError(err)
	defer rdr.Release()

	info, err := s.cl.ExecuteIngest(
		context.TODO(),
		rdr,
		&flightsql.ExecuteIngestOpts{
			TableDefinitionOptions: &flightsql.TableDefinitionOptions{
				IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
				IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionReplace,
			},
			Table: "test_table",
		},
	)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("DoPutCommandStatementIngest not implemented", st.Message())
	s.Zero(info)
}

func (s *UnimplementedFlightSqlServerSuite) TestDoAction() {
	prep, err := s.cl.Prepare(context.TODO(), "IRRELEVANT")
	s.Nil(prep)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("CreatePreparedStatement not implemented", st.Message())
}

func (s *UnimplementedFlightSqlServerSuite) TestCancelFlightInfo() {
	request := flight.CancelFlightInfoRequest{}
	result, err := s.cl.CancelFlightInfo(context.TODO(), &request)
	s.Nil(result)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("CancelFlightInfo not implemented", st.Message())
}

func (s *UnimplementedFlightSqlServerSuite) TestRenewFlightEndpoint() {
	endpoint := flight.FlightEndpoint{}
	request := flight.RenewFlightEndpointRequest{Endpoint: &endpoint}
	renewedEndpoint, err := s.cl.RenewFlightEndpoint(context.TODO(), &request)
	s.Nil(renewedEndpoint)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("RenewFlightEndpoint not implemented", st.Message())
}

func (s *UnimplementedFlightSqlServerSuite) TestSetSessionOptions() {
	opts, err := flight.NewSessionOptionValues(map[string]any{
		"key": "val",
	})
	s.NoError(err)
	res, err := s.cl.SetSessionOptions(context.TODO(), &flight.SetSessionOptionsRequest{SessionOptions: opts})
	s.Nil(res)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("SetSessionOptions not implemented", st.Message())
}

func (s *UnimplementedFlightSqlServerSuite) TestGetSessionOptions() {
	res, err := s.cl.GetSessionOptions(context.TODO(), &flight.GetSessionOptionsRequest{})
	s.Nil(res)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("GetSessionOptions not implemented", st.Message())
}

func (s *UnimplementedFlightSqlServerSuite) TestCloseSession() {
	res, err := s.cl.CloseSession(context.TODO(), &flight.CloseSessionRequest{})
	s.Nil(res)
	st, ok := status.FromError(err)
	s.True(ok)
	s.Equal(codes.Unimplemented, st.Code())
	s.Equal("CloseSession not implemented", st.Message())
}

type FlightSqlServerSessionSuite struct {
	suite.Suite

	s  flight.Server
	cl *flightsql.Client

	sessionManager session.ServerSessionManager
}

func (s *FlightSqlServerSessionSuite) SetupSuite() {
	s.s = flight.NewServerWithMiddleware([]flight.ServerMiddleware{
		flight.CreateServerMiddleware(session.NewServerSessionMiddleware(s.sessionManager)),
	})
	srv := flightsql.NewFlightServer(&testServer{})
	s.s.RegisterFlightService(srv)
	s.s.Init("localhost:0")

	go s.s.Serve()
}

func (s *FlightSqlServerSessionSuite) TearDownSuite() {
	s.s.Shutdown()
}

func (s *FlightSqlServerSessionSuite) SetupTest() {
	middleware := []flight.ClientMiddleware{
		flight.NewClientCookieMiddleware(),
	}
	cl, err := flightsql.NewClient(s.s.Addr().String(), nil, middleware, dialOpts...)
	s.Require().NoError(err)
	s.cl = cl
}

func (s *FlightSqlServerSessionSuite) TearDownTest() {
	s.Require().NoError(s.cl.Close())
	s.cl = nil
}

func (s *FlightSqlServerSessionSuite) TestSetSessionOptions() {
	opts, err := flight.NewSessionOptionValues(map[string]any{
		"foolong":                int64(123),
		"bardouble":              456.0,
		"lol_invalid":            "this won't get set",
		"key_with_invalid_value": "lol_invalid",
		"big_ol_string_list":     []string{"a", "b", "sea", "dee", " ", "  ", "geee", "(づ｡◕‿‿◕｡)づ"},
	})
	s.NoError(err)
	res, err := s.cl.SetSessionOptions(context.TODO(), &flight.SetSessionOptionsRequest{SessionOptions: opts})
	s.NoError(err)
	s.NotNil(res)

	expectedErrs := map[string]*flight.SetSessionOptionsResultError{
		"lol_invalid":            {Value: flight.SetSessionOptionsResultErrorInvalidName},
		"key_with_invalid_value": {Value: flight.SetSessionOptionsResultErrorInvalidValue},
	}

	errs := res.GetErrors()
	s.Equal(len(expectedErrs), len(errs))

	for key, val := range errs {
		s.Equal(expectedErrs[key], val)
	}
}

func (s *FlightSqlServerSessionSuite) TestGetSetGetSessionOptions() {
	ctx := context.TODO()

	var trailer metadata.MD

	getRes, err := s.cl.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(getRes)
	s.Len(getRes.SessionOptions, 0)

	expectedOpts := map[string]any{
		"foolong":            int64(123),
		"bardouble":          456.0,
		"big_ol_string_list": []string{"a", "b", "sea", "dee", " ", "  ", "geee", "(づ｡◕‿‿◕｡)づ"},
	}

	optionVals, err := flight.NewSessionOptionValues(expectedOpts)
	s.NoError(err)
	s.NotNil(optionVals)

	setRes, err := s.cl.SetSessionOptions(ctx, &flight.SetSessionOptionsRequest{SessionOptions: optionVals}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(setRes)
	s.Empty(setRes.Errors)

	getRes2, err := s.cl.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(getRes2)

	opts := getRes2.GetSessionOptions()
	s.Equal(3, len(opts))

	s.Equal(expectedOpts["foolong"], opts["foolong"].GetInt64Value())
	s.Equal(expectedOpts["bardouble"], opts["bardouble"].GetDoubleValue())
	s.Equal(expectedOpts["big_ol_string_list"], opts["big_ol_string_list"].GetStringListValue().GetValues())
}

func (s *FlightSqlServerSessionSuite) TestSetRemoveSessionOptions() {
	ctx := context.TODO()

	var trailer metadata.MD

	initialOpts := map[string]any{
		"foolong":            int64(123),
		"bardouble":          456.0,
		"big_ol_string_list": []string{"a", "b", "sea", "dee", " ", "  ", "geee", "(づ｡◕‿‿◕｡)づ"},
	}

	optionVals, err := flight.NewSessionOptionValues(initialOpts)
	s.NoError(err)
	s.NotNil(optionVals)

	setRes, err := s.cl.SetSessionOptions(ctx, &flight.SetSessionOptionsRequest{SessionOptions: optionVals}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(setRes)
	s.Empty(setRes.Errors)

	removeKeyOpts, err := flight.NewSessionOptionValues(map[string]any{
		"foolong": nil,
	})
	s.NoError(err)
	s.NotNil(removeKeyOpts)

	setRes2, err := s.cl.SetSessionOptions(ctx, &flight.SetSessionOptionsRequest{SessionOptions: removeKeyOpts}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(setRes2)
	s.Empty(setRes2.Errors)

	getRes, err := s.cl.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(getRes)

	opts := getRes.GetSessionOptions()
	s.Equal(2, len(opts))

	s.Equal(initialOpts["bardouble"], opts["bardouble"].GetDoubleValue())
	s.Equal(initialOpts["big_ol_string_list"], opts["big_ol_string_list"].GetStringListValue().GetValues())
}

func (s *FlightSqlServerSessionSuite) TestCloseSession() {
	ctx := context.TODO()
	initialOpts := map[string]any{
		"foolong":            int64(123),
		"bardouble":          456.0,
		"big_ol_string_list": []string{"a", "b", "sea", "dee", " ", "  ", "geee", "(づ｡◕‿‿◕｡)づ"},
	}

	optionVals, err := flight.NewSessionOptionValues(initialOpts)
	s.NoError(err)
	s.NotNil(optionVals)

	setRes, err := s.cl.SetSessionOptions(ctx, &flight.SetSessionOptionsRequest{SessionOptions: optionVals})
	s.NoError(err)
	s.NotNil(setRes)
	s.Empty(setRes.Errors)

	var trailer metadata.MD

	closeRes, err := s.cl.CloseSession(ctx, &flight.CloseSessionRequest{}, grpc.Trailer(&trailer))
	s.NoError(err)
	s.NotNil(closeRes)
	s.Equal(flight.CloseSessionResultClosed, closeRes.GetStatus())

	getRes, err := s.cl.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{})
	s.NoError(err)
	s.NotNil(getRes)

	opts := getRes.GetSessionOptions()
	s.Empty(opts)
}

func TestBaseServer(t *testing.T) {
	suite.Run(t, new(UnimplementedFlightSqlServerSuite))
	suite.Run(t, new(FlightSqlServerSuite))
	suite.Run(t, &FlightSqlServerSessionSuite{sessionManager: session.NewStatefulServerSessionManager()})
	suite.Run(t, &FlightSqlServerSessionSuite{sessionManager: session.NewStatelessServerSessionManager()})
}

// earlyCloseServer models a Flight SQL server whose DoPutPreparedStatementQuery
// handler returns before consuming the client's bound-parameter stream. gRPC
// tears the request stream down as soon as the handler returns, so the client's
// in-flight parameter send races that teardown and observes a bare io.EOF. Per
// gRPC's contract that io.EOF only signals "the stream ended -- receive to learn
// why", so the client must recover the real server status rather than surfacing
// the uninformative EOF (which otherwise reaches callers as "EOF (Unknown)").
type earlyCloseServer struct {
	flightsql.BaseServer
}

func (*earlyCloseServer) CreatePreparedStatement(ctx context.Context, req flightsql.ActionCreatePreparedStatementRequest) (flightsql.ActionCreatePreparedStatementResult, error) {
	return flightsql.ActionCreatePreparedStatementResult{
		Handle: []byte("early-close"),
		ParameterSchema: arrow.NewSchema([]arrow.Field{
			{Name: "n", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		}, nil),
	}, nil
}

func (*earlyCloseServer) DoPutPreparedStatementQuery(ctx context.Context, cmd flightsql.PreparedStatementQuery, reader flight.MessageReader, writer flight.MetadataWriter) ([]byte, error) {
	// Deliberately return without draining reader so the request stream is torn
	// down while the client is still sending its parameters.
	return nil, status.Error(codes.InvalidArgument, "boom")
}

func (*earlyCloseServer) DoPutPreparedStatementUpdate(ctx context.Context, cmd flightsql.PreparedStatementUpdate, reader flight.MessageReader) (int64, error) {
	// Same as the query handler: return without draining reader so the client's
	// parameter send observes the teardown (the ExecuteUpdate path).
	return 0, status.Error(codes.InvalidArgument, "boom")
}

func (*earlyCloseServer) ClosePreparedStatement(ctx context.Context, req flightsql.ActionClosePreparedStatementRequest) error {
	return nil
}

// TestPreparedStatementDoPutEarlyClose is a regression test for a prepared
// statement whose bound-parameter DoPut is torn down early by the server: the
// client must surface the server's real error instead of a bare io.EOF. Both
// the query path (Execute -> bindParameters) and the sibling update path
// (ExecuteUpdate) carry the same fix, so each is exercised as a subtest.
func TestPreparedStatementDoPutEarlyClose(t *testing.T) {
	srv := flight.NewServerWithMiddleware(nil)
	srv.RegisterFlightService(flightsql.NewFlightServer(&earlyCloseServer{}))
	require.NoError(t, srv.Init("localhost:0"))
	go func() { _ = srv.Serve() }()
	defer srv.Shutdown()

	cl, err := flightsql.NewClient(srv.Addr().String(), nil, nil, dialOpts...)
	require.NoError(t, err)
	defer cl.Close()

	ctx := context.Background()

	// run prepares a statement, binds a deliberately large parameter set (well
	// beyond gRPC's flow-control window) and drives exec. Because the server
	// returns without reading, the window never opens, so the client's
	// parameter send blocks and then observes the stream teardown as a bare
	// io.EOF -- deterministically exercising the path that previously leaked
	// "EOF (Unknown)" to the caller. The server's real status must surface.
	run := func(t *testing.T, exec func(*flightsql.PreparedStatement) error) {
		prep, err := cl.Prepare(ctx, "SELECT 1")
		require.NoError(t, err)
		defer prep.Close(ctx)

		bldr := array.NewRecordBuilder(memory.DefaultAllocator, prep.ParameterSchema())
		defer bldr.Release()
		fb := bldr.Field(0).(*array.Int32Builder)
		fb.Reserve(1 << 21)
		for i := 0; i < 1<<21; i++ {
			fb.Append(int32(i))
		}
		rec := bldr.NewRecordBatch()
		defer rec.Release()
		prep.SetParameters(rec)

		err = exec(prep)
		require.Error(t, err)
		st := status.Convert(err)
		require.Equalf(t, codes.InvalidArgument, st.Code(),
			"expected the server's status to be surfaced, not a bare EOF; got: %v", err)
		require.Contains(t, st.Message(), "boom")
	}

	t.Run("Execute", func(t *testing.T) {
		run(t, func(p *flightsql.PreparedStatement) error {
			_, err := p.Execute(ctx)
			return err
		})
	})

	t.Run("ExecuteUpdate", func(t *testing.T) {
		run(t, func(p *flightsql.PreparedStatement) error {
			_, err := p.ExecuteUpdate(ctx)
			return err
		})
	})
}

func TestStatefulServerSessionCookies(t *testing.T) {
	// Generate session IDs deterministically
	sessionIDGenerator := func(ids []string) func() string {
		ch := make(chan string, len(ids))
		for _, id := range ids {
			ch <- id
		}
		close(ch)

		return func() string {
			return <-ch
		}
	}

	factory := session.NewSessionFactory(sessionIDGenerator([]string{"how-now-brown-cow", "unique-new-york"}))
	store := session.NewSessionStore()
	manager := session.NewStatefulServerSessionManager(session.WithFactory(factory), session.WithStore(store))
	middleware := session.NewServerSessionMiddleware(manager)

	srv := flight.NewServerWithMiddleware([]flight.ServerMiddleware{
		flight.CreateServerMiddleware(middleware),
	})
	srv.RegisterFlightService(flightsql.NewFlightServer(&testServer{}))
	srv.Init("localhost:0")

	go srv.Serve()
	defer srv.Shutdown()

	client, err := flightsql.NewClient(
		srv.Addr().String(),
		nil,
		[]flight.ClientMiddleware{
			flight.NewClientCookieMiddleware(),
		},
		dialOpts...,
	)
	require.NoError(t, err)
	defer client.Close()

	var (
		trailer metadata.MD
		session session.ServerSession
	)

	ctx := context.TODO()

	// Get empty session; should create new session since one doesn't exist
	_, err = client.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Client should recieve cookie with new session ID
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session_id=how-now-brown-cow", trailer.Get("set-cookie")[0])

	// Server should add the empty session to its internal store
	session, err = store.Get("how-now-brown-cow")
	require.NoError(t, err)
	require.NotNil(t, session)
	require.Empty(t, session.GetSessionOptions())

	optionVals, err := flight.NewSessionOptionValues(map[string]any{"hello": "world"})
	require.NoError(t, err)
	require.NotNil(t, optionVals)

	// Add option to existing session
	_, err = client.SetSessionOptions(ctx, &flight.SetSessionOptionsRequest{SessionOptions: optionVals}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Server received and used session from existing client cookie, no need to set a new one
	require.Len(t, trailer.Get("set-cookie"), 0)

	// The option we set has been added to the server's state
	session, err = store.Get("how-now-brown-cow")
	require.NoError(t, err)
	require.NotNil(t, session)
	require.Len(t, session.GetSessionOptions(), 1)
	require.Contains(t, session.GetSessionOptions(), "hello")

	// Close the existing session
	_, err = client.CloseSession(ctx, &flight.CloseSessionRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Inform the client that the cookie should be deleted
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session_id=how-now-brown-cow; Max-Age=0", trailer.Get("set-cookie")[0])

	// The session has been removed from the server's internal store
	session, err = store.Get("how-now-brown-cow")
	require.Error(t, err)
	require.Nil(t, session)

	// Get the session; this should create a new session because we just closed the previous one
	_, err = client.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// The client is informed to set a NEW cookie for the newly created session
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session_id=unique-new-york", trailer.Get("set-cookie")[0])

	// The new empty session has been added to the server's internal store
	session, err = store.Get("unique-new-york")
	require.NoError(t, err)
	require.NotNil(t, session)
	require.Empty(t, session.GetSessionOptions())

	// Close the new session
	_, err = client.CloseSession(ctx, &flight.CloseSessionRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Inform the client that the new session's cookie should be deleted
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session_id=unique-new-york; Max-Age=0", trailer.Get("set-cookie")[0])

	// The session has been removed from the server's internal store
	session, err = store.Get("unique-new-york")
	require.Error(t, err)
	require.Nil(t, session)
}

func TestStatelessServerSessionCookies(t *testing.T) {
	manager := session.NewStatelessServerSessionManager()
	middleware := session.NewServerSessionMiddleware(manager)

	srv := flight.NewServerWithMiddleware([]flight.ServerMiddleware{
		flight.CreateServerMiddleware(middleware),
	})
	srv.RegisterFlightService(flightsql.NewFlightServer(&testServer{}))
	srv.Init("localhost:0")

	go srv.Serve()
	defer srv.Shutdown()

	client, err := flightsql.NewClient(
		srv.Addr().String(),
		nil,
		[]flight.ClientMiddleware{
			flight.NewClientCookieMiddleware(),
		},
		dialOpts...,
	)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.TODO()

	// Get empty session; should create new session since one doesn't exist
	trailer := metadata.MD{}
	_, err = client.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Client should recieve cookie with new session token. An empty session is serialized with zero bytes.
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session=", trailer.Get("set-cookie")[0])

	optionVals, err := flight.NewSessionOptionValues(map[string]any{"hello": "world"})
	require.NoError(t, err)
	require.NotNil(t, optionVals)

	// Add option to existing session
	trailer = metadata.MD{}
	_, err = client.SetSessionOptions(ctx, &flight.SetSessionOptionsRequest{SessionOptions: optionVals}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Session state has been modified, so we send a new cookie with the updated session contents
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, `arrow_flight_session=ChAKBWhlbGxvEgcKBXdvcmxk`, trailer.Get("set-cookie")[0]) // base64 of binary '{"hello":"world"}' proto message

	// Close the existing session
	trailer = metadata.MD{}
	_, err = client.CloseSession(ctx, &flight.CloseSessionRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Inform the client that the cookie should be deleted
	//
	// The cookie is in the gRPC trailer because the session may have been closed AFTER the initial headers were sent
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session=ChAKBWhlbGxvEgcKBXdvcmxk; Max-Age=0", trailer.Get("set-cookie")[0])

	// Get the session; his should create a new session because we just closed the previous one
	// Realistically no session is "created", this just happens because the client was told to drop the cookie
	// in the last step.
	trailer = metadata.MD{}
	_, err = client.GetSessionOptions(ctx, &flight.GetSessionOptionsRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// The client is informed to set a NEW cookie for the newly created empty session
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session=", trailer.Get("set-cookie")[0])

	// Close the new session
	trailer = metadata.MD{}
	_, err = client.CloseSession(ctx, &flight.CloseSessionRequest{}, grpc.Trailer(&trailer))
	require.NoError(t, err)

	// Inform the client that the new session's cookie should be deleted
	require.Len(t, trailer.Get("set-cookie"), 1)
	require.Equal(t, "arrow_flight_session=; Max-Age=0", trailer.Get("set-cookie")[0])
}

// updateServer accepts every update and prepared statement.
type updateServer struct {
	flightsql.BaseServer
}

func (*updateServer) BeginTransaction(context.Context, flightsql.ActionBeginTransactionRequest) ([]byte, error) {
	return []byte("txn"), nil
}

func (*updateServer) CreatePreparedStatement(context.Context, flightsql.ActionCreatePreparedStatementRequest) (flightsql.ActionCreatePreparedStatementResult, error) {
	return flightsql.ActionCreatePreparedStatementResult{Handle: []byte("handle")}, nil
}

func (*updateServer) DoPutCommandStatementUpdate(context.Context, flightsql.StatementUpdate) (int64, error) {
	return 5, nil
}

func (*updateServer) DoPutCommandSubstraitPlan(context.Context, flightsql.StatementSubstraitPlan) (int64, error) {
	return 5, nil
}

func (*updateServer) DoPutPreparedStatementUpdate(context.Context, flightsql.PreparedStatementUpdate, flight.MessageReader) (int64, error) {
	return 5, nil
}

func (*updateServer) DoPutPreparedStatementQuery(context.Context, flightsql.PreparedStatementQuery, flight.MessageReader, flight.MetadataWriter) ([]byte, error) {
	return []byte("bound"), nil
}

func (*updateServer) GetFlightInfoPreparedStatement(_ context.Context, _ flightsql.PreparedStatementQuery, desc *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	return &flight.FlightInfo{FlightDescriptor: desc}, nil
}

// doPutStats counts the DoPut calls a client starts and finishes. A call that is
// never finished keeps its goroutine and buffers.
type doPutStats struct {
	started, finished, failed atomic.Int32
}

type doPutKey struct{}

func (s *doPutStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, doPutKey{}, strings.HasSuffix(info.FullMethodName, "/DoPut"))
}

func (s *doPutStats) HandleRPC(ctx context.Context, rpc stats.RPCStats) {
	if !ctx.Value(doPutKey{}).(bool) {
		return
	}
	switch rpc := rpc.(type) {
	case *stats.Begin:
		s.started.Add(1)
	case *stats.End:
		s.finished.Add(1)
		if rpc.Error != nil {
			s.failed.Add(1)
		}
	}
}

func (*doPutStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (*doPutStats) HandleConn(context.Context, stats.ConnStats)                       {}

func TestClientFinishesDoPut(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int32}}, nil)

	var failAfterResult atomic.Bool
	srv := flight.NewServerWithMiddleware(nil, grpc.ChainStreamInterceptor(
		func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			err := handler(srv, stream)
			if err == nil && failAfterResult.Load() && strings.HasSuffix(info.FullMethod, "/DoPut") {
				if err := stream.SendMsg(&pb.PutResult{}); err != nil {
					return err
				}
				return status.Error(codes.Aborted, "commit failed")
			}
			return err
		}))
	srv.RegisterFlightService(flightsql.NewFlightServer(&updateServer{}))
	require.NoError(t, srv.Init("localhost:0"))
	go func() { _ = srv.Serve() }()
	defer srv.Shutdown()

	var calls doPutStats
	cl, err := flightsql.NewClient(srv.Addr().String(), nil, nil, append(dialOpts, grpc.WithStatsHandler(&calls))...)
	require.NoError(t, err)
	defer cl.Close()

	ctx := context.Background()
	txn, err := cl.BeginTransaction(ctx)
	require.NoError(t, err)

	params, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(`[{"n": 1}]`))
	require.NoError(t, err)
	defer params.Release()
	prep, err := cl.Prepare(ctx, "query")
	require.NoError(t, err)
	prep.SetParameters(params)
	defer prep.SetParameters(nil)

	plan := flightsql.SubstraitPlan{Plan: []byte("plan")}
	for _, tt := range []struct {
		name string
		run  func() (int64, error)
	}{
		{"ExecuteUpdate", func() (int64, error) { return cl.ExecuteUpdate(ctx, "query") }},
		{"ExecuteSubstraitUpdate", func() (int64, error) { return cl.ExecuteSubstraitUpdate(ctx, plan) }},
		{"Txn.ExecuteUpdate", func() (int64, error) { return txn.ExecuteUpdate(ctx, "query") }},
		{"Txn.ExecuteSubstraitUpdate", func() (int64, error) { return txn.ExecuteSubstraitUpdate(ctx, plan) }},
		{"PreparedStatement.ExecuteUpdate", func() (int64, error) { return prep.ExecuteUpdate(ctx) }},
		{"PreparedStatement.Execute", func() (int64, error) {
			_, err := prep.Execute(ctx)
			return 5, err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			started, finished := calls.started.Load(), calls.finished.Load()
			n, err := tt.run()
			require.NoError(t, err)
			require.EqualValues(t, 5, n)
			require.Equal(t, started+1, calls.started.Load())
			require.Equal(t, finished+1, calls.finished.Load(), "the call was never finished")
			require.Zero(t, calls.failed.Load())
		})
	}

	t.Run("ExecuteIngest with a failing reader", func(t *testing.T) {
		finished := calls.finished.Load()
		readErr := errors.New("read failed")
		rdr := array.ReaderFromIter(schema, func(yield func(arrow.RecordBatch, error) bool) { yield(nil, readErr) })
		defer rdr.Release()
		_, err := cl.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
			TableDefinitionOptions: &flightsql.TableDefinitionOptions{},
			Table:                  "table",
		})
		require.ErrorIs(t, err, readErr)
		// a cancelled call finishes in the background
		require.Eventually(t, func() bool { return calls.finished.Load() == finished+1 }, 5*time.Second, time.Millisecond)
	})

	t.Run("error after the result", func(t *testing.T) {
		failAfterResult.Store(true)
		for _, tt := range []struct {
			name string
			run  func() (int64, error)
		}{
			{"ExecuteUpdate", func() (int64, error) { return cl.ExecuteUpdate(ctx, "query") }},
			{"ExecuteSubstraitUpdate", func() (int64, error) { return cl.ExecuteSubstraitUpdate(ctx, plan) }},
			{"Txn.ExecuteUpdate", func() (int64, error) { return txn.ExecuteUpdate(ctx, "query") }},
			{"Txn.ExecuteSubstraitUpdate", func() (int64, error) { return txn.ExecuteSubstraitUpdate(ctx, plan) }},
			{"PreparedStatement.ExecuteUpdate", func() (int64, error) { return prep.ExecuteUpdate(ctx) }},
		} {
			t.Run(tt.name, func(t *testing.T) {
				n, err := tt.run()
				require.Equal(t, codes.Aborted, status.Code(err))
				require.EqualValues(t, 5, n)
			})
		}
		_, err := prep.Execute(ctx)
		require.Equal(t, codes.Aborted, status.Code(err))
	})
}
