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
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

var version = ""
var usage = `Parquet Reader (version ` + version + `)
Usage:
  parquet_reader -h | --help
  parquet_reader [--only-metadata] [--no-metadata] [--no-memory-map] [--json] [--csv] [--output=FILE]
                 [--print-key-value-metadata] [--int96-timestamp] [--columns=COLUMNS] <file>
  parquet_reader column-indexes [--columns=COLUMNS] <file>

Commands:
  column-indexes                Print the column indexes for the file.

Options:
  -h --help                     Show this screen.
`

func printUsage(fs *flag.FlagSet) {
	fmt.Fprint(fs.Output(), usage)
	fs.VisitAll(func(f *flag.Flag) {
		name, flagUsage := flag.UnquoteUsage(f)
		flagName := "--" + f.Name
		if name != "" {
			flagName += "=" + name
		}
		fmt.Fprintf(fs.Output(), "  %-30s%s\n", flagName, flagUsage)
	})
}

type columnChunkStats interface {
	StatsSet() (bool, error)
	Statistics() (metadata.TypedStatistics, error)
}

func readColumnStats(chunkMeta columnChunkStats) (metadata.TypedStatistics, bool, error) {
	set, err := chunkMeta.StatsSet()
	if err != nil {
		return nil, false, err
	}
	if !set {
		return nil, false, nil
	}

	stats, err := chunkMeta.Statistics()
	return stats, true, err
}

// outputWriter remembers the first error from the data stream.
type outputWriter struct {
	io.Writer
	err error
}

func (w *outputWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	n, err := w.Writer.Write(p)
	if err != nil {
		w.err = fmt.Errorf("write: %w", err)
	}
	return n, err
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, func(path string) (io.WriteCloser, error) {
		return os.Create(path)
	}))
}

func run(args []string, stdout, stderr io.Writer, createOutput func(string) (io.WriteCloser, error)) (status int) {
	var config struct {
		ColumnIndexes         bool
		PrintKeyValueMetadata bool
		OnlyMetadata          bool
		NoMetadata            bool
		Output                string
		NoMemoryMap           bool
		JSON                  bool
		CSV                   bool
		ParseInt96AsTimestamp bool
		Columns               string
		File                  string
	}

	if len(args) > 0 && args[0] == "column-indexes" {
		config.ColumnIndexes = true
		args = args[1:]
	}

	fs := flag.NewFlagSet("parquet_reader", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.BoolVar(&config.OnlyMetadata, "only-metadata", false, "Stop after printing metadata, no values.")
	fs.BoolVar(&config.NoMetadata, "no-metadata", false, "Do not print metadata.")
	fs.BoolVar(&config.NoMemoryMap, "no-memory-map", false, "Disable memory mapping the file.")
	fs.BoolVar(&config.JSON, "json", false, "Format output as JSON instead of text.")
	fs.BoolVar(&config.CSV, "csv", false, "Format output as CSV instead of text.")
	fs.StringVar(&config.Output, "output", "-", "Specify output `FILE` for data.")
	fs.BoolVar(&config.PrintKeyValueMetadata, "print-key-value-metadata", false, "Print out the key-value metadata.")
	fs.BoolVar(&config.ParseInt96AsTimestamp, "int96-timestamp", false, "Parse INT96 as TIMESTAMP for legacy support.")
	fs.StringVar(&config.Columns, "columns", "", "Specify a subset of `COLUMNS` to print, comma delimited indexes.")
	fs.Usage = func() {
		printUsage(fs)
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 1
	}
	if fs.NArg() != 1 {
		fs.Usage()
		fmt.Fprintln(stderr, "expected exactly one parquet file")
		return 1
	}
	config.File = fs.Arg(0)
	parseInt96AsTimestamp = config.ParseInt96AsTimestamp

	dataOut := &outputWriter{Writer: stdout}
	defer func() {
		if dataOut.err != nil {
			fmt.Fprintf(stderr, "error: output %q: %s\n", config.Output, dataOut.err)
			status = 1
		}
	}()
	if config.Output != "-" {
		fileOut, err := createOutput(config.Output)
		if err != nil {
			fmt.Fprintf(stderr, "error: --output %q cannot be created, %s\n", config.Output, err)
			return 1
		}
		bufOut := bufio.NewWriter(fileOut)
		defer func() {
			if err := bufOut.Flush(); err != nil && dataOut.err == nil {
				dataOut.err = fmt.Errorf("flush: %w", err)
			}
			if err := fileOut.Close(); err != nil && dataOut.err == nil {
				dataOut.err = fmt.Errorf("close: %w", err)
			}
		}()
		dataOut.Writer = bufOut
	}

	if config.CSV && config.JSON {
		fmt.Fprintln(stderr, "error: both --json and --csv outputs selected.")
		return 1
	}

	selectedColumns := []int{}
	if config.Columns != "" {
		for _, c := range strings.Split(config.Columns, ",") {
			cval, err := strconv.Atoi(c)
			if err != nil {
				fmt.Fprintln(stderr, "error: --columns needs to be comma-delimited integers")
				return 1
			}
			selectedColumns = append(selectedColumns, cval)
		}
	}

	rdr, err := file.OpenParquetFile(config.File, !config.NoMemoryMap)
	if err != nil {
		fmt.Fprintln(stderr, "error opening parquet file: ", err)
		return 1
	}

	defer rdr.Close()

	fileMetadata := rdr.MetaData()

	if config.ColumnIndexes {
		idxRdr := rdr.GetPageIndexReader()
		for i := 0; i < fileMetadata.NumRowGroups(); i++ {
			rgIdxRdr, err := idxRdr.RowGroup(i)
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}

			fmt.Printf("row-group %d:\n", i)
			for idx, c := range fileMetadata.Schema.Columns() {
				colIdx, err := rgIdxRdr.GetColumnIndex(idx)
				if err != nil {
					fmt.Fprintln(stderr, err)
					return 1
				}

				if colIdx != nil {
					fmt.Printf("\ncolumn index for column %s:\nBoundary order: %s\n",
						c.ColumnPath(), colIdx.GetBoundaryOrder())
					dumpColumnIndex(colIdx)
				}

				offsetIdx, err := rgIdxRdr.GetOffsetIndex(idx)
				if err != nil {
					fmt.Fprintln(stderr, err)
					return 1
				}

				if offsetIdx != nil {
					fmt.Printf("\noffset index for column %s:\n", c.ColumnPath())
					dumpOffsetIndex(offsetIdx)
				}
			}
		}
		return 0
	}

	if !config.NoMetadata {
		fmt.Println("File name:", config.File)
		fmt.Println("Version:", fileMetadata.Version())
		fmt.Println("Created By:", fileMetadata.GetCreatedBy())
		fmt.Println("Num Rows:", rdr.NumRows())

		keyvaluemeta := fileMetadata.KeyValueMetadata()
		if config.PrintKeyValueMetadata && keyvaluemeta != nil {
			fmt.Println("Key Value File Metadata:", keyvaluemeta.Len(), "entries")
			keys := keyvaluemeta.Keys()
			values := keyvaluemeta.Values()
			for i := 0; i < keyvaluemeta.Len(); i++ {
				fmt.Printf("Key nr %d %s: %s\n", i, keys[i], values[i])
			}
		}

		fmt.Println("Number of RowGroups:", rdr.NumRowGroups())
		fmt.Println("Number of Real Columns:", fileMetadata.Schema.Root().NumFields())
		fmt.Println("Number of Columns:", fileMetadata.Schema.NumColumns())
	}

	if len(selectedColumns) == 0 {
		for i := 0; i < fileMetadata.Schema.NumColumns(); i++ {
			selectedColumns = append(selectedColumns, i)
		}
	} else {
		for _, c := range selectedColumns {
			if c < 0 || c >= fileMetadata.Schema.NumColumns() {
				fmt.Fprintln(stderr, "selected column is out of range")
				return 1
			}
		}
	}

	if !config.NoMetadata {
		fmt.Println("Number of Selected Columns:", len(selectedColumns))
		for _, c := range selectedColumns {
			descr := fileMetadata.Schema.Column(c)
			fmt.Printf("Column %d: %s (%s", c, descr.Path(), descr.PhysicalType())
			if descr.ConvertedType() != schema.ConvertedTypes.None {
				fmt.Printf("/%s", descr.ConvertedType())
				if descr.ConvertedType() == schema.ConvertedTypes.Decimal {
					dec := descr.LogicalType().(schema.DecimalLogicalType)
					fmt.Printf("(%d,%d)", dec.Precision(), dec.Scale())
				}
			}
			fmt.Print(")\n")
		}
	}

	for r := 0; r < rdr.NumRowGroups(); r++ {
		if !config.NoMetadata {
			fmt.Println("--- Row Group:", r, " ---")
		}

		rgr := rdr.RowGroup(r)
		rowGroupMeta := rgr.MetaData()
		if !config.NoMetadata {
			fmt.Println("--- Total Bytes:", rowGroupMeta.TotalByteSize(), " ---")
			fmt.Println("--- Rows:", rgr.NumRows(), " ---")
		}

		for _, c := range selectedColumns {
			chunkMeta, err := rowGroupMeta.ColumnChunk(c)
			if err != nil {
				log.Print(err)
				return 1
			}

			if !config.NoMetadata {
				fmt.Println("Column", c)
				stats, set, err := readColumnStats(chunkMeta)
				if err != nil {
					log.Printf("unable to read statistics for column=%d: %s", c, err)
					return 1
				}
				if set {
					fmt.Printf(" Values: %d", chunkMeta.NumValues())
					if stats.HasMinMax() {
						fmt.Printf(", Min: %v, Max: %v",
							metadata.GetStatValue(stats.Type(), stats.EncodeMin()),
							metadata.GetStatValue(stats.Type(), stats.EncodeMax()))
					}
					if stats.HasNullCount() {
						fmt.Printf(", Null Values: %d", stats.NullCount())
					}
					if stats.HasDistinctCount() {
						fmt.Printf(", Distinct Values: %d", stats.DistinctCount())
					}
					fmt.Println()
				} else {
					fmt.Println(" Values:", chunkMeta.NumValues(), "Statistics Not Set")
				}

				fmt.Print(" Compression: ", chunkMeta.Compression())
				fmt.Print(", Encodings:")
				for _, enc := range chunkMeta.Encodings() {
					fmt.Print(" ", enc)
				}
				fmt.Println()

				fmt.Print(" Uncompressed Size: ", chunkMeta.TotalUncompressedSize())
				fmt.Println(", Compressed Size:", chunkMeta.TotalCompressedSize())
			}
		}

		if config.OnlyMetadata {
			continue
		}

		if !config.NoMetadata {
			fmt.Println("--- Values ---")
		}

		switch {
		case config.JSON:
			fmt.Fprint(dataOut, "[")

			scanners := make([]*Dumper, len(selectedColumns))
			fields := make([]string, len(selectedColumns))
			for idx, c := range selectedColumns {
				col, err := rgr.Column(c)
				if err != nil {
					log.Printf("unable to fetch column=%d err=%s", c, err)
					return 1
				}
				scanners[idx] = createDumper(col)
				fields[idx] = col.Descriptor().Path()
			}

			var line string
			for {
				if line == "" {
					line = "\n  {"
				} else {
					line = ",\n  {"
				}

				data := false
				first := true
				for idx, s := range scanners {
					val, ok, err := s.Next()
					if err != nil {
						log.Print(err)
						return 1
					}
					if ok {
						if !data {
							fmt.Fprint(dataOut, line)
						}
						data = true
						if val == nil {
							continue
						}
						if !first {
							fmt.Fprint(dataOut, ",")
						}
						first = false
						switch val.(type) {
						case bool, int32, int64, float32, float64:
						default:
							val = s.FormatValue(val, 0)
						}
						jsonVal, err := json.Marshal(val)
						if err != nil {
							fmt.Fprintf(stderr, "error: marshalling json for %+v, %s\n", val, err)
							return 1
						}
						fmt.Fprintf(dataOut, "\n    %q: %s", fields[idx], jsonVal)
					}
				}
				if !data {
					break
				}
				fmt.Fprint(dataOut, "\n  }")
			}

			fmt.Fprintln(dataOut, "\n]")
		case config.CSV:
			scanners := make([]*Dumper, len(selectedColumns))
			for idx, c := range selectedColumns {
				if idx > 0 {
					fmt.Fprint(dataOut, ",")
				}
				col, err := rgr.Column(c)
				if err != nil {
					log.Printf("unable to fetch col=%d err=%s", c, err)
					return 1
				}
				scanners[idx] = createDumper(col)
				fmt.Fprintf(dataOut, "%q", col.Descriptor().Path())
			}
			fmt.Fprintln(dataOut)

			var line string
			for {
				data := false
				for idx, s := range scanners {
					if idx > 0 {
						if data {
							fmt.Fprint(dataOut, ",")
						} else {
							line += ","
						}
					}
					val, ok, err := s.Next()
					if err != nil {
						log.Print(err)
						return 1
					}
					if ok {
						if !data {
							fmt.Fprint(dataOut, line)
						}
						data = true
						if val == nil {
							fmt.Fprint(dataOut, "")
							continue
						}
						switch val.(type) {
						case bool, int32, int64, parquet.Int96, float32, float64:
							fmt.Fprintf(dataOut, "%v", val)
						default:
							fmt.Fprintf(dataOut, "%q", s.FormatValue(val, 0))
						}
					} else {
						if data {
							fmt.Fprint(dataOut, ",")
						} else {
							line += ","
						}
					}
				}
				if !data {
					break
				}
				fmt.Fprintln(dataOut)
				line = ""
			}
			fmt.Fprintln(dataOut)
		default:
			const colwidth = 18

			scanners := make([]*Dumper, len(selectedColumns))
			for idx, c := range selectedColumns {
				col, err := rgr.Column(c)
				if err != nil {
					log.Printf("unable to fetch column=%d err=%s", c, err)
					return 1
				}
				scanners[idx] = createDumper(col)
				fmt.Fprintf(dataOut, fmt.Sprintf("%%-%ds|", colwidth), col.Descriptor().Name())
			}
			fmt.Fprintln(dataOut)

			var line string
			for {
				data := false
				for _, s := range scanners {
					val, ok, err := s.Next()
					if err != nil {
						log.Print(err)
						return 1
					}
					if ok {
						if !data {
							fmt.Fprint(dataOut, line)
						}
						fmt.Fprint(dataOut, s.FormatValue(val, colwidth), "|")
						data = true
					} else {
						if data {
							fmt.Fprintf(dataOut, fmt.Sprintf("%%-%ds|", colwidth), "")
						} else {
							line += fmt.Sprintf(fmt.Sprintf("%%-%ds|", colwidth), "")
						}
					}
				}
				if !data {
					break
				}
				fmt.Fprintln(dataOut)
				line = ""
			}
			fmt.Fprintln(dataOut)
		}
	}
	return 0
}
