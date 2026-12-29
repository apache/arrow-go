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

//go:build go1.18
// +build go1.18

package driver_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql/driver"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql/example"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

type recordingAllocator struct {
	memory.Allocator
	allocated atomic.Bool
}

func (a *recordingAllocator) Allocate(size int) []byte {
	a.allocated.Store(true)
	return a.Allocator.Allocate(size)
}

func (a *recordingAllocator) Reallocate(size int, b []byte) []byte {
	a.allocated.Store(true)
	return a.Allocator.Reallocate(size, b)
}

const defaultTableName = "drivertest"

var defaultStatements = map[string]string{
	"create table": `
CREATE TABLE %s (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name varchar(100),
  value int
);`,
	"insert":            `INSERT INTO %s (name, value) VALUES ('%s', %d);`,
	"query":             `SELECT * FROM %s;`,
	"constraint query":  `SELECT * FROM %s WHERE name LIKE '%%%s%%'`,
	"placeholder query": `SELECT * FROM %s WHERE name LIKE ?`,
}

type SqlTestSuite struct {
	suite.Suite

	Config     driver.DriverConfig
	TableName  string
	Statements map[string]string

	createServer func() (flight.Server, string, error)
	startServer  func(flight.Server) error
	stopServer   func(flight.Server)
}

func (s *SqlTestSuite) SetupSuite() {
	if s.TableName == "" {
		s.TableName = defaultTableName
	}

	if s.Statements == nil {
		s.Statements = make(map[string]string)
	}
	// Fill in the statements. Keep statements already defined e.g. by the
	// user or suite-generator.
	for k, v := range defaultStatements {
		if _, found := s.Statements[k]; !found {
			s.Statements[k] = v
		}
	}

	require.Contains(s.T(), s.Statements, "create table")
	require.Contains(s.T(), s.Statements, "insert")
	require.Contains(s.T(), s.Statements, "query")
	require.Contains(s.T(), s.Statements, "constraint query")
	require.Contains(s.T(), s.Statements, "placeholder query")
}

func execFixture(t *testing.T, db *sql.DB, query string) sql.Result {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	result, err := db.ExecContext(ctx, query)
	require.NoError(t, err)
	return result
}

func (s *SqlTestSuite) TestOpenClose() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	require.NoError(t, db.Close())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestCreateTable() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	result, err := db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	affected, err := result.RowsAffected()
	require.Equal(t, int64(0), affected)
	require.NoError(t, err)

	last, err := result.LastInsertId()
	require.Equal(t, int64(-1), last)
	require.ErrorIs(t, err, driver.ErrNotSupported)

	require.NoError(t, db.Close())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestInsert() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Create the table
	_, err = db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	values := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	var stmts []string
	for k, v := range values {
		stmts = append(stmts, fmt.Sprintf(s.Statements["insert"], s.TableName, k, v))
	}
	result, err := db.Exec(strings.Join(stmts, "\n"))
	require.NoError(t, err)

	affected, err := result.RowsAffected()
	require.Equal(t, int64(1), affected)
	require.NoError(t, err)

	require.NoError(t, db.Close())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestQuery() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Create the table
	_, err = db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	expected := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	var stmts []string
	for k, v := range expected {
		stmts = append(stmts, fmt.Sprintf(s.Statements["insert"], s.TableName, k, v))
	}
	_, err = db.Exec(strings.Join(stmts, "\n"))
	require.NoError(t, err)

	rows, err := db.Query(fmt.Sprintf(s.Statements["query"], s.TableName))
	require.NoError(t, err)

	// Check result
	actual := make(map[string]int, len(expected))
	for rows.Next() {
		var name string
		var id, value int
		require.NoError(t, rows.Scan(&id, &name, &value))
		actual[name] = value
	}
	require.NoError(t, db.Close())
	require.EqualValues(t, expected, actual)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestQueryWithEmptyResultset() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Create the table
	_, err = db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	rows, err := db.Query(fmt.Sprintf(s.Statements["query"], s.TableName))
	require.NoError(t, err)
	require.False(t, rows.Next())

	row := db.QueryRow(fmt.Sprintf(s.Statements["query"], s.TableName))
	require.NotNil(t, row)
	require.NoError(t, row.Err())

	target := make(map[string]any)
	err = row.Scan(&target)
	require.ErrorIs(t, err, sql.ErrNoRows)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestPreparedQuery() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Create the table
	_, err = db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	expected := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	var stmts []string
	for k, v := range expected {
		stmts = append(stmts, fmt.Sprintf(s.Statements["insert"], s.TableName, k, v))
	}
	_, err = db.Exec(strings.Join(stmts, "\n"))
	require.NoError(t, err)

	// Do query
	stmt, err := db.Prepare(fmt.Sprintf(s.Statements["query"], s.TableName))
	require.NoError(t, err)

	rows, err := stmt.Query()
	require.NoError(t, err)

	// Check result
	actual := make(map[string]int, len(expected))
	for rows.Next() {
		var name string
		var id, value int
		require.NoError(t, rows.Scan(&id, &name, &value))
		actual[name] = value
	}
	require.NoError(t, db.Close())
	require.EqualValues(t, expected, actual)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsManualPrematureClose tests concurrent rows implementation for closing right after loading.
// Is expected that rows' internal engine update its status, preventing errors and inconsistent further operations.
func (s *SqlTestSuite) TestRowsManualPrematureClose() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsManualPrematureClose`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount int = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	rows, err := db.QueryContext(context.TODO(), sqlSelectAll)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	// Close Rows normally
	require.NoError(t, rows.Close())

	require.False(t, rows.Next())

	// Safe double-closing
	require.NoError(t, rows.Close())

	// Columns() should return an error after rows.Close() (sql: Rows are closed)
	columns, err := rows.Columns()
	require.Error(t, err)
	require.Empty(t, columns)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsNormalExhaustion tests concurrent rows implementation for normal query/netx/close operation
func (s *SqlTestSuite) TestRowsNormalExhaustion() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsNormalExhaustion`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount int = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do Query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	rows, err := db.QueryContext(ctx, sqlSelectAll)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	var (
		actualCount = 0
		xid,
		xvalue int
		xname string
	)

	for rows.Next() {
		require.NoError(t, rows.Scan(&xid, &xname, &xvalue))
		actualCount++
	}

	require.Equal(t, rowCount, actualCount)
	require.NoError(t, rows.Close())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsPrematureCloseDuringNextLoop ensures that:
// - closing during Next() loop doesn't trigger concurrency errors.
// - the interation is properly/promptly interrupted.
func (s *SqlTestSuite) TestRowsPrematureCloseDuringNextLoop() {
	t := s.T()

	// Create and start the server.
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table.
	const tableName = `TestRowsPrematureCloseDuringNextLoop`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	time.Sleep(200 * time.Millisecond)
	// Do query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	rows, err := db.QueryContext(context.TODO(), sqlSelectAll)
	require.NoError(t, err)
	require.NotNil(t, rows)

	const closeAfterNRows = 10
	var (
		i,
		xid,
		xvalue int
		xname string
	)

	for rows.Next() {
		err = rows.Scan(&xid, &xname, &xvalue)
		require.NoError(t, err)

		i++
		if i >= closeAfterNRows {
			require.NoError(t, rows.Close())
		}
	}
	require.NoError(t, rows.Err())

	require.Equal(t, closeAfterNRows, i)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsInterruptionByContextManualCancellation cancels the context before it starts retrieving rows.Next().
// it gives time for cancellation propagation, and ensures that no further data was retrieved.
func (s *SqlTestSuite) TestRowsInterruptionByContextManualCancellation() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsInterruptionByContextManualCancellation`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	rows, err := db.QueryContext(ctx, sqlSelectAll)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	defer rows.Close()

	go cancel()

	time.Sleep(100 * time.Millisecond)

	count := 0
	for rows.Next() {
		count++
	}

	require.Zero(t, count)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsInterruptionByContextTimeout forces a timeout, and ensures no further data is retrieved after that.
func (s *SqlTestSuite) TestRowsInterruptionByContextTimeout() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsInterruptionByContextTimeout`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const (
		timeout      = 1500 * time.Millisecond
		sqlSelectAll = `SELECT id, name, value FROM ` + tableName
	)

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	rows, err := db.QueryContext(ctx, sqlSelectAll)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	defer rows.Close()

	// eventually, after time.Sleep(), the context will be cancelled.
	// then, rows.Next() should return false, and <-ctx.Done() will never be tested.
	for rows.Next() {
		select {
		case <-ctx.Done():
			t.Fatal("cancellation didn't prevent more records to be read")
		default:
			time.Sleep(time.Second)
		}
	}

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsManualPrematureCloseStmt tests concurrent rows implementation for closing right after loading.
// Is expected that rows' internal engine update its status, preventing errors and inconsistent further operations.
func (s *SqlTestSuite) TestRowsManualPrematureCloseStmt() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsManualPrematureCloseStmt`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount int = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	stmt, err := db.PrepareContext(ctx, sqlSelectAll)
	require.NoError(t, err)

	rows, err := stmt.QueryContext(ctx)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	// Close Rows normally
	require.NoError(t, rows.Close())

	require.False(t, rows.Next())

	// Safe double-closing
	require.NoError(t, rows.Close())

	// Columns() should return an error after rows.Close() (sql: Rows are closed)
	columns, err := rows.Columns()
	require.Error(t, err)
	require.Empty(t, columns)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsNormalExhaustionStmt tests concurrent rows implementation for normal query/netx/close operation
func (s *SqlTestSuite) TestRowsNormalExhaustionStmt() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsNormalExhaustionStmt`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount int = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do Query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	stmt, err := db.PrepareContext(ctx, sqlSelectAll)
	require.NoError(t, err)

	rows, err := stmt.QueryContext(ctx)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	var (
		actualCount = 0
		xid,
		xvalue int
		xname string
	)

	for rows.Next() {
		require.NoError(t, rows.Scan(&xid, &xname, &xvalue))
		actualCount++
	}

	require.Equal(t, rowCount, actualCount)
	require.NoError(t, rows.Close())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsPrematureCloseDuringNextLoopStmt ensures that:
// - closing during Next() loop doesn't trigger concurrency errors.
// - the interation is properly/promptly interrupted.
func (s *SqlTestSuite) TestRowsPrematureCloseDuringNextLoopStmt() {
	t := s.T()

	// Create and start the server.
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table.
	const tableName = `TestRowsPrematureCloseDuringNextLoopStmt`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	stmt, err := db.PrepareContext(ctx, sqlSelectAll)
	require.NoError(t, err)

	rows, err := stmt.QueryContext(ctx)

	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	const closeAfterNRows = 10
	var (
		i,
		xid,
		xvalue int
		xname string
	)

	for rows.Next() {
		err = rows.Scan(&xid, &xname, &xvalue)
		require.NoError(t, err)

		i++
		if i >= closeAfterNRows {
			require.NoError(t, rows.Close())
		}
	}

	require.Equal(t, closeAfterNRows, i)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsInterruptionByContextManualCancellationStmt cancels the context before it starts retrieving rows.Next().
// it gives time for cancellation propagation, and ensures that no further data was retrieved.
func (s *SqlTestSuite) TestRowsInterruptionByContextManualCancellationStmt() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsInterruptionByContextManualCancellationStmt`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const sqlSelectAll = `SELECT id, name, value FROM ` + tableName

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	stmt, err := db.PrepareContext(ctx, sqlSelectAll)
	require.NoError(t, err)

	rows, err := stmt.QueryContext(ctx)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	defer rows.Close()

	go cancel()

	time.Sleep(100 * time.Millisecond)

	count := 0
	for rows.Next() {
		count++
	}

	require.Zero(t, count)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

// TestRowsInterruptionByContextTimeoutStmt forces a timeout, and ensures no further data is retrieved after that.
func (s *SqlTestSuite) TestRowsInterruptionByContextTimeoutStmt() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()

	defer s.stopServer(server)

	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr

	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)

	defer db.Close()

	// Create the table
	const tableName = `TestRowsInterruptionByContextTimeoutStmt`
	const ddlCreateTable = `CREATE TABLE ` + tableName + ` (id INTEGER PRIMARY KEY AUTOINCREMENT, name VARCHAR(300), value INT);`

	_, err = db.Exec(ddlCreateTable)
	require.NoError(t, err)

	// generate data enough for chunked concurrent test:
	const rowCount = 6000
	const randStringLen = 250
	const sqlInsert = `INSERT INTO ` + tableName + ` (name,value) VALUES `

	gen := rand.New(rand.NewSource(time.Now().UnixNano()))

	var sb strings.Builder
	sb.WriteString(sqlInsert)

	for i := 0; i < rowCount; i++ {
		fmt.Fprintf(&sb, `('%s', %d),`, getRandomString(gen, randStringLen), gen.Int())
	}

	insertQuery := strings.TrimSuffix(sb.String(), ",")

	rs := execFixture(t, db, insertQuery)

	insertedRows, err := rs.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(rowCount), insertedRows)

	// Do query
	const (
		timeout      = 1500 * time.Millisecond
		sqlSelectAll = `SELECT id, name, value FROM ` + tableName
	)

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	stmt, err := db.PrepareContext(ctx, sqlSelectAll)
	require.NoError(t, err)

	rows, err := stmt.QueryContext(ctx)
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.NoError(t, rows.Err())

	defer rows.Close()

	// eventually, after time.Sleep(), the context will be cancelled.
	// then, rows.Next() should return false, and <-ctx.Done() will never be tested.
	for rows.Next() {
		select {
		case <-ctx.Done():
			t.Fatal("cancellation didn't prevent more records to be read")
		default:
			time.Sleep(time.Second)
		}
	}

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestPreparedQueryWithConstraint() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Create the table
	_, err = db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	data := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	var stmts []string
	for k, v := range data {
		stmts = append(stmts, fmt.Sprintf(s.Statements["insert"], s.TableName, k, v))
	}
	_, err = db.Exec(strings.Join(stmts, "\n"))
	require.NoError(t, err)

	// Do query
	stmt, err := db.Prepare(fmt.Sprintf(s.Statements["constraint query"], s.TableName, "one"))
	require.NoError(t, err)

	rows, err := stmt.Query()
	require.NoError(t, err)

	// Check result
	expected := map[string]int{
		"one":       1,
		"minus one": -1,
	}
	actual := make(map[string]int, len(expected))
	for rows.Next() {
		var name string
		var id, value int
		require.NoError(t, rows.Scan(&id, &name, &value))
		actual[name] = value
	}
	require.NoError(t, db.Close())
	require.EqualValues(t, expected, actual)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestPreparedQueryWithPlaceholder() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Create the table
	_, err = db.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	data := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	var stmts []string
	for k, v := range data {
		stmts = append(stmts, fmt.Sprintf(s.Statements["insert"], s.TableName, k, v))
	}
	_, err = db.Exec(strings.Join(stmts, "\n"))
	require.NoError(t, err)

	// Do query
	query := fmt.Sprintf(s.Statements["placeholder query"], s.TableName)
	stmt, err := db.Prepare(query)
	require.NoError(t, err)

	params := []interface{}{"%%one%%"}
	rows, err := stmt.Query(params...)
	require.NoError(t, err)

	// Check result
	expected := map[string]int{
		"one":       1,
		"minus one": -1,
	}
	actual := make(map[string]int, len(expected))
	for rows.Next() {
		var name string
		var id, value int
		require.NoError(t, rows.Scan(&id, &name, &value))
		actual[name] = value
	}
	require.NoError(t, db.Close())
	require.EqualValues(t, expected, actual)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestTxRollback() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	tx, err := db.Begin()
	require.NoError(t, err)

	// Create the table
	_, err = tx.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	data := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	for k, v := range data {
		stmt := fmt.Sprintf(s.Statements["insert"], s.TableName, k, v)
		_, err = tx.Exec(stmt)
		require.NoError(t, err)
	}

	// Rollback the transaction
	require.NoError(t, tx.Rollback())

	// Check result
	tbls := `SELECT name FROM sqlite_schema WHERE type ='table' AND name NOT LIKE 'sqlite_%';`
	rows, err := db.Query(tbls)
	require.NoError(t, err)
	count := 0
	for rows.Next() {
		count++
	}
	require.Equal(t, 0, count)
	require.NoError(t, db.Close())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestTxQueryContextUsesTransaction() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)

	// Create table and insert one row inside the transaction.
	_, err = tx.ExecContext(ctx, fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, fmt.Sprintf(s.Statements["insert"], s.TableName, "inside-tx", 123))
	require.NoError(t, err)

	// This zero-argument query must execute inside the active transaction.
	var count int
	err = tx.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s", s.TableName)).Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	require.NoError(t, tx.Rollback())

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

func (s *SqlTestSuite) TestTxCommit() {
	t := s.T()

	// Create and start the server
	server, addr, err := s.createServer()
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.NoError(s.T(), s.startServer(server))
	}()
	defer s.stopServer(server)
	time.Sleep(100 * time.Millisecond)

	// Configure client
	cfg := s.Config
	cfg.Address = addr
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	tx, err := db.Begin()
	require.NoError(t, err)

	// Create the table
	_, err = tx.Exec(fmt.Sprintf(s.Statements["create table"], s.TableName))
	require.NoError(t, err)

	// Insert data
	data := map[string]int{
		"zero":      0,
		"one":       1,
		"minus one": -1,
		"twelve":    12,
	}
	for k, v := range data {
		stmt := fmt.Sprintf(s.Statements["insert"], s.TableName, k, v)
		_, err = tx.Exec(stmt)
		require.NoError(t, err)
	}

	// Commit the transaction
	require.NoError(t, tx.Commit())

	// Check if the table exists
	tbls := `SELECT name FROM sqlite_schema WHERE type ='table' AND name NOT LIKE 'sqlite_%';`
	rows, err := db.Query(tbls)
	require.NoError(t, err)

	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.Contains(t, tables, "drivertest")

	// Check the actual data
	stmt, err := db.Prepare(fmt.Sprintf(s.Statements["query"], s.TableName))
	require.NoError(t, err)

	rows, err = stmt.Query()
	require.NoError(t, err)

	// Check result
	actual := make(map[string]int, len(data))
	for rows.Next() {
		var name string
		var id, value int
		require.NoError(t, rows.Scan(&id, &name, &value))
		actual[name] = value
	}
	require.NoError(t, db.Close())
	require.EqualValues(t, data, actual)

	// Tear-down server
	s.stopServer(server)
	wg.Wait()
}

/*** BACKEND tests ***/

func TestSqliteBackend(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	s := &SqlTestSuite{
		Config: driver.DriverConfig{
			Timeout: 5 * time.Second,
		},
	}

	s.createServer = func() (flight.Server, string, error) {
		server := flight.NewServerWithMiddleware(nil)

		// Setup the SQLite backend
		db, err := sql.Open("sqlite", ":memory:")
		if err != nil {
			return nil, "", err
		}
		sqliteServer, err := example.NewSQLiteFlightSQLServer(db)
		if err != nil {
			return nil, "", err
		}
		sqliteServer.Alloc = mem

		// Connect the FlightSQL frontend to the backend
		server.RegisterFlightService(flightsql.NewFlightServer(sqliteServer))
		if err := server.Init("localhost:0"); err != nil {
			return nil, "", err
		}
		server.SetShutdownOnSignals(os.Interrupt, os.Kill)
		return server, server.Addr().String(), nil
	}
	s.startServer = func(server flight.Server) error { return server.Serve() }
	s.stopServer = func(server flight.Server) { server.Shutdown() }

	suite.Run(t, s)
}

func TestUnixSocketConnection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("windows socket paths cannot be used as a URL path")
	}

	// keep the socket path short, macOS limits it to 104 bytes
	dir, err := os.MkdirTemp("", "flightsql")
	require.NoError(t, err)
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "server.sock")

	lis, err := net.Listen("unix", sock)
	require.NoError(t, err)

	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	defer db.Close()
	sqliteServer, err := example.NewSQLiteFlightSQLServer(db)
	require.NoError(t, err)

	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(sqliteServer))
	server.InitListener(lis)
	go server.Serve()
	defer server.Shutdown()

	client, err := sql.Open("flightsql", "grpc+unix://"+sock+"?timeout=5s")
	require.NoError(t, err)
	defer client.Close()

	var value int64
	require.NoError(t, client.QueryRow("SELECT 42").Scan(&value))
	require.EqualValues(t, 42, value)
}

func TestPreparedStatementSchema(t *testing.T) {
	// Setup the expected test
	backend := &MockServer{
		PreparedStatementParameterSchema: arrow.NewSchema([]arrow.Field{{Type: &arrow.StringType{}, Nullable: false}}, nil),
		DataSchema: arrow.NewSchema([]arrow.Field{
			{Name: "time", Type: &arrow.Time64Type{Unit: arrow.Nanosecond}, Nullable: true},
			{Name: "value", Type: &arrow.Int64Type{}, Nullable: false},
		}, nil),
		Data: "[]",
	}

	// Instantiate a mock server
	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(backend))
	require.NoError(t, server.Init("localhost:0"))
	server.SetShutdownOnSignals(os.Interrupt, os.Kill)
	go server.Serve()
	defer server.Shutdown()

	// Configure client
	alloc := &recordingAllocator{Allocator: memory.DefaultAllocator}
	cfg := driver.DriverConfig{
		Timeout: 5 * time.Second,
		Address: server.Addr().String(),
	}
	connector := &driver.Connector{}
	require.NoError(t, connector.ConfigureWithAllocator(&cfg, alloc))
	db := sql.OpenDB(connector)
	defer db.Close()

	// Do query
	stmt, err := db.Prepare("SELECT * FROM foo WHERE name LIKE ?")
	require.NoError(t, err)

	_, err = stmt.Query()
	require.ErrorContains(t, err, "expected 1 arguments, got 0")

	// Test for error issues by driver
	_, err = stmt.Query(23)
	require.ErrorContains(t, err, "invalid value type int64 for builder *array.StringBuilder")

	rows, err := stmt.Query("master")
	require.NoError(t, err)
	require.NotNil(t, rows)
	require.True(t, alloc.allocated.Load())
}

func TestPreparedStatementNoSchema(t *testing.T) {
	// Setup the expected test
	backend := &MockServer{
		DataSchema: arrow.NewSchema([]arrow.Field{
			{Name: "time", Type: &arrow.Time64Type{Unit: arrow.Nanosecond}, Nullable: true},
			{Name: "value", Type: &arrow.Int64Type{}, Nullable: false},
		}, nil),
		Data:                            "[]",
		ExpectedPreparedStatementSchema: arrow.NewSchema([]arrow.Field{{Type: &arrow.StringType{}, Nullable: false}}, nil),
	}

	// Instantiate a mock server
	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(backend))
	require.NoError(t, server.Init("localhost:0"))
	server.SetShutdownOnSignals(os.Interrupt, os.Kill)
	go server.Serve()
	defer server.Shutdown()

	// Configure client
	cfg := driver.DriverConfig{
		Timeout: 5 * time.Second,
		Address: server.Addr().String(),
	}
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Do query
	stmt, err := db.Prepare("SELECT * FROM foo WHERE name LIKE ?")
	require.NoError(t, err)

	_, err = stmt.Query()
	require.NoError(t, err, "expected 1 arguments, got 0")

	// Test for error issued by server due to missing parameter schema
	_, err = stmt.Query(23)
	require.ErrorContains(t, err, "parameter schema: unexpected")

	rows, err := stmt.Query("master")
	require.NoError(t, err)
	require.NotNil(t, rows)
}

func TestNoPreparedStatementImplemented(t *testing.T) {
	// Setup the expected test
	backend := &MockServer{
		DataSchema: arrow.NewSchema([]arrow.Field{
			{Name: "time", Type: &arrow.Time64Type{Unit: arrow.Nanosecond}, Nullable: true},
			{Name: "value", Type: &arrow.Int64Type{}, Nullable: false},
		}, nil),
		Data:                   "[]",
		PreparedStatementError: "not supported",
	}

	// Instantiate a mock server
	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(backend))
	require.NoError(t, server.Init("localhost:0"))
	server.SetShutdownOnSignals(os.Interrupt, os.Kill)
	go server.Serve()
	defer server.Shutdown()

	// Configure client
	cfg := driver.DriverConfig{
		Timeout: 5 * time.Second,
		Address: server.Addr().String(),
	}
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	// Do query
	_, err = db.Query("SELECT * FROM foo")
	require.NoError(t, err)
}

func TestQueryDrainsBufferedRowsBeforeStreamError(t *testing.T) {
	backend := &MockServer{
		DataSchema: arrow.NewSchema([]arrow.Field{
			{Name: "value", Type: &arrow.Int64Type{}, Nullable: false},
		}, nil),
		Data:      `[{"value": 1}]`,
		DataError: "stream failed",
	}

	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(backend))
	require.NoError(t, server.Init("localhost:0"))
	server.SetShutdownOnSignals(os.Interrupt, os.Kill)
	go server.Serve()
	defer server.Shutdown()

	cfg := driver.DriverConfig{Timeout: 5 * time.Second, Address: server.Addr().String()}
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	defer db.Close()

	rows, err := db.Query("SELECT * FROM foo")
	require.NoError(t, err)
	defer rows.Close()

	var got []int64
	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
		got = append(got, v)
	}
	require.ErrorContains(t, rows.Err(), "stream failed")
	require.Equal(t, []int64{1}, got)
}

func TestQueryColumnsAcrossEndpoints(t *testing.T) {
	releaseSecond := make(chan struct{})
	backend := &multiEndpointServer{
		firstData:     `[{"value": 7}]`,
		secondData:    `[{"value": 7}]`,
		releaseSecond: releaseSecond,
	}
	db := openMultiEndpointDB(t, backend)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT * FROM foo")
	require.NoError(t, err)
	defer rows.Close()

	wantColumns := []string{"value"}
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Equal(t, wantColumns, columns)
	close(releaseSecond)
	for i := 0; i < 100; i++ {
		columns, err := rows.Columns()
		require.NoError(t, err)
		require.Equal(t, wantColumns, columns)
	}

	for _, want := range []int64{7, 7} {
		require.True(t, rows.Next())
		var got int64
		require.NoError(t, rows.Scan(&got))
		require.Equal(t, want, got)
	}
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"first", "second"}, backend.requestedTickets())
}

func TestQueryEmptyEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name       string
		secondData string
	}{
		{name: "empty first", secondData: `[{"value": 7}]`},
		{name: "all empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openMultiEndpointDB(t, &multiEndpointServer{secondData: tc.secondData})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rows, err := db.QueryContext(ctx, "SELECT * FROM foo")
			require.NoError(t, err)
			defer rows.Close()

			columns, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, []string{"value"}, columns)
			if tc.secondData != "" {
				require.True(t, rows.Next())
				var value int64
				require.NoError(t, rows.Scan(&value))
				require.Equal(t, int64(7), value)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	}
}

func TestQueryCloseBeforeSecondEndpointResponds(t *testing.T) {
	backend := &multiEndpointServer{
		firstData:     `[{"value": 7}]`,
		releaseSecond: make(chan struct{}),
	}
	db := openMultiEndpointDB(t, backend)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT * FROM foo")
	require.NoError(t, err)
	defer rows.Close()
	require.Eventually(t, func() bool {
		return len(backend.requestedTickets()) == 2
	}, time.Second, time.Millisecond)
	require.NoError(t, rows.Close())
	require.NoError(t, ctx.Err())
}

func TestQueryStopsAfterEndpointStreamError(t *testing.T) {
	backend := &multiEndpointServer{
		firstData:  `[{"value": 1}]`,
		secondData: `[{"value": 2}]`,
		firstError: errors.New("stream failed"),
	}
	db := openMultiEndpointDB(t, backend)

	rows, err := db.Query("SELECT * FROM foo")
	require.NoError(t, err)
	defer rows.Close()

	var got []int64
	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
		got = append(got, v)
	}
	require.ErrorContains(t, rows.Err(), "stream failed")
	require.Equal(t, []int64{1}, got)
	require.Equal(t, []string{"first"}, backend.requestedTickets())
}

func openMultiEndpointDB(t *testing.T, backend *multiEndpointServer) *sql.DB {
	t.Helper()
	server := flight.NewServerWithMiddleware(nil)
	server.RegisterFlightService(flightsql.NewFlightServer(backend))
	require.NoError(t, server.Init("localhost:0"))
	go server.Serve()
	t.Cleanup(server.Shutdown)

	cfg := driver.DriverConfig{Timeout: 5 * time.Second, Address: server.Addr().String()}
	db, err := sql.Open("flightsql", cfg.DSN())
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}

type multiEndpointServer struct {
	flightsql.BaseServer
	firstData, secondData string
	firstError            error
	releaseSecond         <-chan struct{}

	mu        sync.Mutex
	requested []string
}

func (s *multiEndpointServer) requestedTickets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requested...)
}

func (s *multiEndpointServer) GetFlightInfoStatement(_ context.Context, _ flightsql.StatementQuery, desc *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	endpoints := make([]*flight.FlightEndpoint, 0, 2)
	for _, handle := range []string{"first", "second"} {
		ticket, err := flightsql.CreateStatementQueryTicket([]byte(handle))
		if err != nil {
			return nil, err
		}
		endpoints = append(endpoints, &flight.FlightEndpoint{Ticket: &flight.Ticket{Ticket: ticket}})
	}
	return &flight.FlightInfo{
		FlightDescriptor: desc,
		Endpoint:         endpoints,
		TotalRecords:     -1,
		TotalBytes:       -1,
	}, nil
}

func (s *multiEndpointServer) DoGetStatement(ctx context.Context, ticket flightsql.StatementQueryTicket) (*arrow.Schema, <-chan flight.StreamChunk, error) {
	handle := string(ticket.GetStatementHandle())
	s.mu.Lock()
	s.requested = append(s.requested, handle)
	s.mu.Unlock()

	var data string
	switch handle {
	case "first":
		data = s.firstData
	case "second":
		if s.releaseSecond != nil {
			select {
			case <-s.releaseSecond:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		data = s.secondData
	default:
		return nil, nil, fmt.Errorf("unknown ticket %q", handle)
	}

	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
	chunks := make(chan flight.StreamChunk, 2)
	if data != "" {
		record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data))
		if err != nil {
			return nil, nil, err
		}
		chunks <- flight.StreamChunk{Data: record}
	}
	if handle == "first" && s.firstError != nil {
		chunks <- flight.StreamChunk{Err: s.firstError}
	}
	close(chunks)
	return schema, chunks, nil
}

// Mockup database server
type MockServer struct {
	flightsql.BaseServer
	DataSchema                       *arrow.Schema
	PreparedStatementParameterSchema *arrow.Schema
	PreparedStatementError           string
	Data                             string
	DataError                        string

	ExpectedPreparedStatementSchema *arrow.Schema
}

func (s *MockServer) CreatePreparedStatement(ctx context.Context, req flightsql.ActionCreatePreparedStatementRequest) (flightsql.ActionCreatePreparedStatementResult, error) {
	if s.PreparedStatementError != "" {
		return flightsql.ActionCreatePreparedStatementResult{}, errors.New(s.PreparedStatementError)
	}
	return flightsql.ActionCreatePreparedStatementResult{
		Handle:          []byte("prepared"),
		DatasetSchema:   s.DataSchema,
		ParameterSchema: s.PreparedStatementParameterSchema,
	}, nil
}

func (s *MockServer) DoPutPreparedStatementQuery(ctx context.Context, qry flightsql.PreparedStatementQuery, r flight.MessageReader, w flight.MetadataWriter) ([]byte, error) {
	if s.ExpectedPreparedStatementSchema != nil {
		if !s.ExpectedPreparedStatementSchema.Equal(r.Schema()) {
			return nil, errors.New("parameter schema: unexpected")
		}
		// See GH-35328: drain remaining batches before returning to avoid
		// the io.EOF race between server close and client Write. The other
		// success path below already does this; this branch must too.
		for r.Next() {
		}
		return qry.GetPreparedStatementHandle(), nil
	}

	if s.PreparedStatementParameterSchema != nil && !s.PreparedStatementParameterSchema.Equal(r.Schema()) {
		return nil, fmt.Errorf("parameter schema: %w", arrow.ErrInvalid)
	}

	// GH-35328: it's rare, but this function can complete execution and return
	// closing the reader *after* the schema is written but *before* the parameter batch
	// is written (race condition based on goroutine scheduling). In that situation,
	// the client call to Write the parameter record batch will return an io.EOF because
	// this end of the connection will have closed before it attempted to send the batch.
	// This created a flaky test situation that was difficult to reproduce (1-4 failures
	// in 5000 runs). We can avoid this flakiness by simply *explicitly* draining the
	// record batch messages from the reader before returning.
	for r.Next() {
	}

	return qry.GetPreparedStatementHandle(), nil
}

func (s *MockServer) DoGetStatement(ctx context.Context, ticket flightsql.StatementQueryTicket) (*arrow.Schema, <-chan flight.StreamChunk, error) {
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, s.DataSchema, strings.NewReader(s.Data))
	if err != nil {
		return nil, nil, err
	}
	chunk := make(chan flight.StreamChunk)
	go func() {
		defer close(chunk)
		chunk <- flight.StreamChunk{
			Data: record,
			Desc: nil,
			Err:  nil,
		}
		if s.DataError != "" {
			chunk <- flight.StreamChunk{Err: errors.New(s.DataError)}
		}
	}()
	return s.DataSchema, chunk, nil
}

func (s *MockServer) GetFlightInfoPreparedStatement(ctx context.Context, stmt flightsql.PreparedStatementQuery, desc *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	handle := stmt.GetPreparedStatementHandle()
	ticket, err := flightsql.CreateStatementQueryTicket(handle)
	if err != nil {
		return nil, err
	}
	return &flight.FlightInfo{
		FlightDescriptor: desc,
		Endpoint: []*flight.FlightEndpoint{
			{Ticket: &flight.Ticket{Ticket: ticket}},
		},
		TotalRecords: -1,
		TotalBytes:   -1,
	}, nil
}

func (s *MockServer) GetFlightInfoStatement(_ context.Context, query flightsql.StatementQuery, desc *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	handle := query.GetTransactionId()
	ticket, err := flightsql.CreateStatementQueryTicket(handle)
	if err != nil {
		return nil, err
	}
	return &flight.FlightInfo{
		FlightDescriptor: desc,
		Endpoint: []*flight.FlightEndpoint{
			{Ticket: &flight.Ticket{Ticket: ticket}},
		},
		TotalRecords: -1,
		TotalBytes:   -1,
	}, nil
}

const getRandomStringCharset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789. "

var getRandomStringCharsetLen = len(getRandomStringCharset)

func getRandomString(gen *rand.Rand, length int) string {
	result := make([]byte, length)

	for i := range result {
		result[i] = getRandomStringCharset[rand.Intn(getRandomStringCharsetLen)]
	}

	return string(result)
}
