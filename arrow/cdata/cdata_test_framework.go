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

//go:build test
// +build test

package cdata

// #include <stdlib.h>
// #include <stdint.h>
// #include <string.h>
// #include <errno.h>
// #include "abi.h"
// #include "helpers.h"
//
// void setup_array_stream_test(const int n_batches, struct ArrowArrayStream* out);
// static struct ArrowArray* get_test_arr() {
//   struct ArrowArray* array = (struct ArrowArray*)malloc(sizeof(struct ArrowArray));
//   memset(array, 0, sizeof(*array));
//   return array;
// }
// static struct ArrowArrayStream* get_test_stream() {
//	struct ArrowArrayStream* out = (struct ArrowArrayStream*)malloc(sizeof(struct ArrowArrayStream));
//	memset(out, 0, sizeof(struct ArrowArrayStream));
//	return out;
// }
//
// static struct ArrowAsyncDeviceStreamHandler* get_test_async_handler() {
// 	struct ArrowAsyncDeviceStreamHandler* handler =
// 		(struct ArrowAsyncDeviceStreamHandler*)malloc(sizeof(struct ArrowAsyncDeviceStreamHandler));
// 	memset(handler, 0, sizeof(*handler));
// 	return handler;
// }
//
// static struct ArrowAsyncProducer* get_test_async_producer(ArrowDeviceType device_type) {
// 	struct ArrowAsyncProducer* producer =
// 		(struct ArrowAsyncProducer*)malloc(sizeof(struct ArrowAsyncProducer));
// 	memset(producer, 0, sizeof(*producer));
// 	producer->device_type = device_type;
// 	return producer;
// }
//
// static int call_async_on_schema(struct ArrowAsyncDeviceStreamHandler* handler, struct ArrowSchema* schema) {
// 	return handler->on_schema(handler, schema);
// }
//
// static void call_async_release(struct ArrowAsyncDeviceStreamHandler* handler) {
// 	handler->release(handler);
// }
//
// static volatile int g_async_released;
// static volatile int g_async_late_requests;
// static volatile int g_async_extracts;
// static struct ArrowAsyncProducer* g_async_producer;
//
// static void test_async_request(struct ArrowAsyncProducer* p, int64_t n) {
// 	if (__atomic_load_n(&g_async_released, __ATOMIC_SEQ_CST)) __atomic_fetch_add(&g_async_late_requests, 1, __ATOMIC_SEQ_CST);
// }
//
// static int async_late_requests() { return g_async_late_requests; }
// static int async_extracts() { return g_async_extracts; }
// static void free_async_producer() { free(g_async_producer); }
//
// static void test_async_cancel(struct ArrowAsyncProducer* p) {}
//
// static int test_async_extract(struct ArrowAsyncTask* task, struct ArrowDeviceArray* out) {
// 	// stay busy until release so the later tasks are still buffered then
// 	while (!__atomic_load_n(&g_async_released, __ATOMIC_SEQ_CST)) {}
// 	__atomic_fetch_add(&g_async_extracts, 1, __ATOMIC_SEQ_CST);
// 	return EINVAL; // no data; consumer skips the task
// }
//
// // run_async_producer acts as a conforming producer: n tasks, end of
// // stream, then release. request() calls after release are counted.
// static int run_async_producer(struct ArrowAsyncDeviceStreamHandler* handler, struct ArrowSchema* schema, int n) {
// 	__atomic_store_n(&g_async_released, 0, __ATOMIC_SEQ_CST);
// 	g_async_late_requests = g_async_extracts = 0;
// 	g_async_producer = get_test_async_producer(ARROW_DEVICE_CPU);
// 	g_async_producer->request = test_async_request;
// 	g_async_producer->cancel = test_async_cancel;
// 	handler->producer = g_async_producer;
// 	int rc = handler->on_schema(handler, schema);
// 	for (int i = 0; rc == 0 && i < n; i++) {
// 		struct ArrowAsyncTask task = {test_async_extract, NULL};
// 		rc = handler->on_next_task(handler, &task, NULL);
// 	}
// 	if (rc == 0) rc = handler->on_next_task(handler, NULL, NULL);
// 	handler->release(handler);
// 	// from here the producer may be freed
// 	__atomic_store_n(&g_async_released, 1, __ATOMIC_SEQ_CST);
// 	return rc;
// }
//
// static volatile int g_async_cancelled;
//
// static void test_async_cancel_flag(struct ArrowAsyncProducer* p) { __atomic_store_n(&g_async_cancelled, 1, __ATOMIC_SEQ_CST); }
//
// // counts only extracts whose out is NULL
// static int test_async_extract_null(struct ArrowAsyncTask* task, struct ArrowDeviceArray* out) {
// 	if (out == NULL) __atomic_fetch_add(&g_async_extracts, 1, __ATOMIC_SEQ_CST);
// 	return 0;
// }
//
// // run_async_cancel_producer waits for cancel, then, as the spec allows,
// // still sends n tasks and releases.
// static int run_async_cancel_producer(struct ArrowAsyncDeviceStreamHandler* handler, struct ArrowSchema* schema, int n) {
// 	g_async_cancelled = g_async_extracts = 0;
// 	g_async_producer = get_test_async_producer(ARROW_DEVICE_CPU);
// 	g_async_producer->request = test_async_request;
// 	g_async_producer->cancel = test_async_cancel_flag;
// 	handler->producer = g_async_producer;
// 	int rc = handler->on_schema(handler, schema);
// 	while (rc == 0 && !__atomic_load_n(&g_async_cancelled, __ATOMIC_SEQ_CST)) {}
// 	for (int i = 0; rc == 0 && i < n; i++) {
// 		struct ArrowAsyncTask task = {test_async_extract_null, NULL};
// 		rc = handler->on_next_task(handler, &task, NULL);
// 	}
// 	handler->release(handler);
// 	return rc;
// }
//
// void release_test_arr(struct ArrowArray* arr);
//
// static int32_t* get_data() {
//	int32_t* data = malloc(sizeof(int32_t)*10);
//  for (int i = 0; i < 10; ++i) { data[i] = i+1; }
//	return data;
// }
// void export_int32_type(struct ArrowSchema* schema);
// void export_int32_array(const int32_t*, int64_t, struct ArrowArray*);
// void export_str_array_with_nulls(int64_t nitems, struct ArrowArray* out);
// int test1_is_released();
// void export_watched_schema(const char* dict_format, struct ArrowSchema* out);
// int get_watched_direct_releases();
// void test_primitive(struct ArrowSchema* schema, const char* fmt);
// void free_malloced_schemas(struct ArrowSchema**);
// struct ArrowSchema** test_lists(const char** fmts, const char** names, const int* nullflags, const int n);
// struct ArrowSchema** test_struct(const char** fmts, const char** names, int64_t* flags, const int n);
// struct ArrowSchema** test_map(const char** fmts, const char** names, int64_t* flags, const int n);
// struct ArrowSchema** test_schema(const char** fmts, const char** names, int64_t* flags, const int n);
// struct ArrowSchema** test_union(const char** fmts, const char** names, int64_t* flags, const int n);
// int test_exported_stream(struct ArrowArrayStream* stream);
// void test_stream_schema_fallible(struct ArrowArrayStream* stream);
// int confuse_go_gc(struct ArrowArrayStream* stream, unsigned int seed);
// extern void releaseTestArr(struct ArrowArray* array);
// extern void goReleaseTestArray(struct ArrowArray* array);
// void* wrap_counting_release(struct ArrowArray* arr);
// int get_counting_release_count(void* cr);
// void* setup_single_array_stream(struct ArrowArray* arr, struct ArrowSchema* sc, struct ArrowArrayStream* out);
// int get_single_array_stream_release_count(void* stream_state);
// void* setup_counting_stream(struct ArrowArrayStream* inner, int fail_schema, int fail_next_at, struct ArrowArrayStream* out);
// void get_counting_stream_counts(void* state, int* stream_releases, int* batches_out, int* batch_releases);
import "C"

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime/cgo"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/internal"
	"github.com/apache/arrow-go/v18/arrow/memory/mallocator"
)

const (
	cEINVAL           = int(C.EINVAL)
	flagIsNullable    = C.ARROW_FLAG_NULLABLE
	flagMapKeysSorted = C.ARROW_FLAG_MAP_KEYS_SORTED
)

var (
	metadata1 = arrow.NewMetadata([]string{"key1", "key2"}, []string{"", "bar"})
	metadata2 = arrow.NewMetadata([]string{"key"}, []string{"abcde"})
)

func exportInt32TypeSchema() CArrowSchema {
	var s CArrowSchema
	C.export_int32_type(&s)
	return s
}

func exportStrArrayWithNulls(nitems int64) CArrowArray {
	var arr CArrowArray
	C.export_str_array_with_nulls(C.int64_t(nitems), &arr)
	return arr
}

func schemaIsReleased(s *CArrowSchema) bool {
	return C.ArrowSchemaIsReleased(s) == 1
}

func setCSchemaChildCount(s *CArrowSchema, n int64) {
	s.n_children = C.int64_t(n)
}

func getMetadataKeys() ([]string, []string) {
	return []string{"key1", "key2"}, []string{"key"}
}

func getMetadataValues() ([]string, []string) {
	return []string{"", "bar"}, []string{"abcde"}
}

func exportInt32Array() *CArrowArray {
	arr := C.get_test_arr()
	C.export_int32_array(C.get_data(), C.int64_t(10), arr)
	return arr
}

func freeCArray(arr *CArrowArray) {
	C.free(unsafe.Pointer(arr))
}

func setCArrayLength(arr *CArrowArray, length int64) {
	arr.length = C.int64_t(length)
}

func setCArrayCounts(arr *CArrowArray, nBuffers, nChildren int64) {
	arr.n_buffers = C.int64_t(nBuffers)
	arr.n_children = C.int64_t(nChildren)
}

func setCArrayBuffers(arr *CArrowArray, n int) {
	arr.buffers = (*unsafe.Pointer)(C.calloc(C.size_t(n), C.size_t(unsafe.Sizeof(uintptr(0)))))
}

func freeCArrayBuffers(arr *CArrowArray) {
	C.free(unsafe.Pointer(arr.buffers))
	arr.buffers = nil
}

func isReleased(arr *CArrowArray) bool {
	return C.ArrowArrayIsReleased(arr) == 1
}

func test1IsReleased() bool {
	return C.test1_is_released() == 1
}

// watchedSchema returns struct<f0: dictionary<int32, dictFormat>> and a count of
// the child and dictionary releases made other than by its own callback.
func watchedSchema(dictFormat string) (*CArrowSchema, func() int) {
	format := C.CString(dictFormat)
	sc := (*CArrowSchema)(C.calloc(1, C.sizeof_struct_ArrowSchema))
	C.export_watched_schema(format, sc)
	return sc, func() int {
		C.free(unsafe.Pointer(format))
		C.free(unsafe.Pointer(sc))
		return int(C.get_watched_direct_releases())
	}
}

func testPrimitive(fmtstr string) CArrowSchema {
	var s CArrowSchema
	fmt := C.CString(fmtstr)
	C.test_primitive(&s, fmt)
	return s
}

func freeMallocedSchemas(schemas **CArrowSchema) {
	C.free_malloced_schemas(schemas)
}

func testAsyncHandler() *CArrowAsyncDeviceStreamHandler {
	return C.get_test_async_handler()
}

func freeAsyncHandler(h *CArrowAsyncDeviceStreamHandler) {
	C.free(unsafe.Pointer(h))
}

// asyncOnSchemaThenRelease acts as a producer whose device is CPU (or CUDA
// when cpu is false): it calls the on_schema callback of handler with schema
// and then, as a producer must once on_schema returned an error, its release
// callback. It returns the status on_schema returned and whether release
// marked handler as released.
func asyncOnSchemaThenRelease(handler *CArrowAsyncDeviceStreamHandler, schema *CArrowSchema, cpu bool) (status int, released bool) {
	deviceType := C.ArrowDeviceType(C.ARROW_DEVICE_CPU)
	if !cpu {
		deviceType = C.ArrowDeviceType(C.ARROW_DEVICE_CUDA)
	}
	producer := C.get_test_async_producer(deviceType)
	defer C.free(unsafe.Pointer(producer))

	handler.producer = producer
	status = int(C.call_async_on_schema(handler, schema))
	if status != 0 {
		C.call_async_release(handler)
	}
	return status, handler.release == nil
}

// asyncProduceThenRelease runs a producer that sends n tasks and end of
// stream and then releases handler. Call freeAsyncProducer once the
// consumer is done.
func asyncProduceThenRelease(handler *CArrowAsyncDeviceStreamHandler, schema *CArrowSchema, n int) {
	C.run_async_producer(handler, schema, C.int(n))
}

// asyncCancelThenProduce runs a producer that waits for cancel, sends n
// tasks and releases handler. Call freeAsyncProducer once the consumer is
// done. asyncProducerCounts then returns the tasks extracted with NULL.
func asyncCancelThenProduce(handler *CArrowAsyncDeviceStreamHandler, schema *CArrowSchema, n int) {
	C.run_async_cancel_producer(handler, schema, C.int(n))
}

// asyncProducerCounts returns the request calls made after release and
// the tasks extracted.
func asyncProducerCounts() (late, extracts int) {
	return int(C.async_late_requests()), int(C.async_extracts())
}

func freeAsyncProducer() {
	C.free_async_producer()
}

func testNested(fmts, names []string, isnull []bool) **CArrowSchema {
	if len(fmts) != len(names) {
		panic("testing nested lists must have same size fmts and names")
	}
	cfmts := make([]*C.char, len(fmts))
	cnames := make([]*C.char, len(names))
	nulls := make([]C.int, len(isnull))

	for i := range fmts {
		cfmts[i] = C.CString(fmts[i])
		cnames[i] = C.CString(names[i])
	}

	for i, v := range isnull {
		if v {
			nulls[i] = C.ARROW_FLAG_NULLABLE
		} else {
			nulls[i] = 0
		}
	}

	return C.test_lists((**C.char)(unsafe.Pointer(&cfmts[0])), (**C.char)(unsafe.Pointer(&cnames[0])), (*C.int)(unsafe.Pointer(&nulls[0])), C.int(len(fmts)))
}

func testStruct(fmts, names []string, flags []int64) **CArrowSchema {
	if len(fmts) != len(names) || len(names) != len(flags) {
		panic("testing structs must all have the same size slices in args")
	}

	cfmts := make([]*C.char, len(fmts))
	cnames := make([]*C.char, len(names))
	cflags := make([]C.int64_t, len(flags))

	for i := range fmts {
		cfmts[i] = C.CString(fmts[i])
		cnames[i] = C.CString(names[i])
		cflags[i] = C.int64_t(flags[i])
	}

	return C.test_struct((**C.char)(unsafe.Pointer(&cfmts[0])), (**C.char)(unsafe.Pointer(&cnames[0])), (*C.int64_t)(unsafe.Pointer(&cflags[0])), C.int(len(fmts)))
}

func testMap(fmts, names []string, flags []int64) **CArrowSchema {
	if len(fmts) != len(names) || len(names) != len(flags) {
		panic("testing maps must all have the same size slices in args")
	}

	cfmts := make([]*C.char, len(fmts))
	cnames := make([]*C.char, len(names))
	cflags := make([]C.int64_t, len(flags))

	for i := range fmts {
		cfmts[i] = C.CString(fmts[i])
		cnames[i] = C.CString(names[i])
		cflags[i] = C.int64_t(flags[i])
	}

	return C.test_map((**C.char)(unsafe.Pointer(&cfmts[0])), (**C.char)(unsafe.Pointer(&cnames[0])), (*C.int64_t)(unsafe.Pointer(&cflags[0])), C.int(len(fmts)))
}

func testUnion(fmts, names []string, flags []int64) **CArrowSchema {
	if len(fmts) != len(names) || len(names) != len(flags) {
		panic("testing unions must all have the same size slices in args")
	}

	cfmts := make([]*C.char, len(fmts))
	cnames := make([]*C.char, len(names))
	cflags := make([]C.int64_t, len(flags))

	for i := range fmts {
		cfmts[i] = C.CString(fmts[i])
		cnames[i] = C.CString(names[i])
		cflags[i] = C.int64_t(flags[i])
	}

	return C.test_union((**C.char)(unsafe.Pointer(&cfmts[0])), (**C.char)(unsafe.Pointer(&cnames[0])), (*C.int64_t)(unsafe.Pointer(&cflags[0])), C.int(len(fmts)))
}

func testSchema(fmts, names []string, flags []int64) **CArrowSchema {
	if len(fmts) != len(names) || len(names) != len(flags) {
		panic("testing structs must all have the same size slices in args")
	}

	cfmts := make([]*C.char, len(fmts))
	cnames := make([]*C.char, len(names))
	cflags := make([]C.int64_t, len(flags))

	for i := range fmts {
		cfmts[i] = C.CString(fmts[i])
		cnames[i] = C.CString(names[i])
		cflags[i] = C.int64_t(flags[i])
	}

	return C.test_schema((**C.char)(unsafe.Pointer(&cfmts[0])), (**C.char)(unsafe.Pointer(&cnames[0])), (*C.int64_t)(unsafe.Pointer(&cflags[0])), C.int(len(fmts)))
}

func freeAny[T any](alloc *mallocator.Mallocator, p *T, n int) {
	raw := unsafe.Slice((*byte)(unsafe.Pointer(p)), int(unsafe.Sizeof(*p))*n)
	alloc.Free(raw)
}

func freeTestMallocatorArr(carr *CArrowArray, alloc *mallocator.Mallocator) {
	freeAny(alloc, carr, 1)
}

func getTestArr(alloc *mallocator.Mallocator) *CArrowArray {
	raw := alloc.Allocate(C.sizeof_struct_ArrowArray)
	return (*CArrowArray)(unsafe.Pointer(&raw[0]))
}

type testReleaser struct {
	alloc *mallocator.Mallocator
	bufs  [][]byte
}

//export releaseTestArr
func releaseTestArr(arr *CArrowArray) {
	if C.ArrowArrayIsReleased(arr) == 1 {
		return
	}
	defer C.ArrowArrayMarkReleased(arr)

	h := getHandle(arr.private_data)
	tr := h.Value().(*testReleaser)

	alloc := tr.alloc
	for _, b := range tr.bufs {
		alloc.Free(b)
	}

	if arr.n_buffers > 0 {
		freeAny(alloc, arr.buffers, int(arr.n_buffers))
	}

	if arr.dictionary != nil {
		C.ArrowArrayRelease(arr.dictionary)
		freeAny(alloc, arr.dictionary, 1)
	}

	if arr.n_children > 0 {
		children := unsafe.Slice(arr.children, arr.n_children)
		for _, c := range children {
			C.ArrowArrayRelease(c)
			freeTestMallocatorArr(c, alloc)
		}

		freeAny(alloc, arr.children, int(arr.n_children))
	}

	h.Delete()
	C.free(unsafe.Pointer(arr.private_data))
}

func allocateBufferMallocatorPtrArr(alloc *mallocator.Mallocator, n int) []*C.void {
	raw := alloc.Allocate(int(unsafe.Sizeof((*C.void)(nil))) * n)
	return unsafe.Slice((**C.void)(unsafe.Pointer(&raw[0])), n)
}

func allocateChildrenPtrArr(alloc *mallocator.Mallocator, n int) []*CArrowArray {
	raw := alloc.Allocate(int(unsafe.Sizeof((*CArrowArray)(nil))) * n)
	return unsafe.Slice((**CArrowArray)(unsafe.Pointer(&raw[0])), n)
}

func createCArr(arr arrow.Array, alloc *mallocator.Mallocator) *CArrowArray {
	var (
		carr      = getTestArr(alloc)
		children  = (**CArrowArray)(nil)
		nchildren = C.int64_t(0)
	)

	switch arr := arr.(type) {
	case array.ListLike:
		clist := allocateChildrenPtrArr(alloc, 1)
		clist[0] = createCArr(arr.ListValues(), alloc)
		children = (**CArrowArray)(unsafe.Pointer(&clist[0]))
		nchildren += 1
	case *array.Struct:
		if arr.NumField() == 0 {
			break
		}
		clist := allocateChildrenPtrArr(alloc, arr.NumField())
		for i := 0; i < arr.NumField(); i++ {
			clist[i] = createCArr(arr.Field(i), alloc)
			nchildren += 1
		}
		children = (**CArrowArray)(unsafe.Pointer(&clist[0]))
	case *array.RunEndEncoded:
		clist := allocateChildrenPtrArr(alloc, 2)
		clist[0] = createCArr(arr.RunEndsArr(), alloc)
		clist[1] = createCArr(arr.Values(), alloc)
		children = (**CArrowArray)(unsafe.Pointer(&clist[0]))
		nchildren += 2
	case array.Union:
		if arr.NumFields() == 0 {
			break
		}
		clist := allocateChildrenPtrArr(alloc, arr.NumFields())
		for i := 0; i < arr.NumFields(); i++ {
			clist[i] = createCArr(arr.Field(i), alloc)
			nchildren += 1
		}
		children = (**CArrowArray)(unsafe.Pointer(&clist[0]))
	}

	carr.children = children
	carr.n_children = nchildren
	carr.dictionary = nil
	carr.length = C.int64_t(arr.Len())
	carr.null_count = C.int64_t(arr.NullN())
	carr.offset = C.int64_t(arr.Data().Offset())
	carr.release = (*[0]byte)(C.goReleaseTestArray)
	tr := &testReleaser{alloc: alloc}
	h := cgo.NewHandle(tr)
	carr.private_data = createHandle(h)

	buffers := arr.Data().Buffers()
	bufOffset, nbuffers := 0, len(buffers)
	hasValidityBitmap := internal.DefaultHasValidityBitmap(arr.DataType().ID())
	if nbuffers > 0 && !hasValidityBitmap {
		nbuffers--
		bufOffset++
	}

	if nbuffers == 0 {
		return carr
	}

	tr.bufs = make([][]byte, 0, nbuffers)
	cbufs := allocateBufferMallocatorPtrArr(alloc, nbuffers)
	for i, b := range buffers[bufOffset:] {
		if b != nil && b.Len() > 0 {
			raw := alloc.Allocate(b.Len())
			copy(raw, b.Bytes())
			tr.bufs = append(tr.bufs, raw)
			cbufs[i] = (*C.void)(unsafe.Pointer(&raw[0]))
		} else {
			cbufs[i] = nil
		}
	}

	carr.n_buffers = C.int64_t(len(cbufs))
	if len(cbufs) > 0 {
		carr.buffers = (*unsafe.Pointer)(unsafe.Pointer(&cbufs[0]))
	}

	return carr
}

func createTestStreamObj() *CArrowArrayStream {
	return C.get_test_stream()
}

func arrayStreamTest() *CArrowArrayStream {
	st := C.get_test_stream()
	C.setup_array_stream_test(2, st)
	return st
}

func releaseStreamTest(st *CArrowArrayStream) {
	C.free(unsafe.Pointer(st))
}

func exportedStreamTest(reader array.RecordReader) error {
	out := C.get_test_stream()
	ExportRecordReader(reader, out)
	rc := C.test_exported_stream(out)
	C.free(unsafe.Pointer(out))
	if rc == 0 {
		return nil
	}
	return fmt.Errorf("Exported stream test failed with return code %d", int(rc))
}

func roundTripStreamTest(reader array.RecordReader) error {
	out := C.get_test_stream()
	defer C.free(unsafe.Pointer(out))
	ExportRecordReader(reader, out)
	rdr, err := ImportCRecordReader(out, nil)

	if err != nil {
		return err
	}

	for {
		_, err = rdr.Read()
		if errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return err
		}
	}
	return nil
}

func fallibleSchemaTestDeprecated() (err error) {
	stream := CArrowArrayStream{}
	C.test_stream_schema_fallible(&stream)

	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("Panicked: %#v", r)
		}
	}()
	_ = ImportCArrayStream(&stream, nil)
	return nil
}

func fallibleSchemaTest() error {
	stream := CArrowArrayStream{}
	C.test_stream_schema_fallible(&stream)

	_, err := ImportCRecordReader(&stream, nil)
	if err != nil {
		return err
	}
	return nil
}

func confuseGoGc(reader array.RecordReader) error {
	out := C.get_test_stream()
	ExportRecordReader(reader, out)
	rc := C.confuse_go_gc(out, C.uint(rand.Int()))
	C.free(unsafe.Pointer(out))
	if rc == 0 {
		return nil
	}
	return fmt.Errorf("Exported stream test failed with return code %d", int(rc))
}

func wrapCountingRelease(arr *CArrowArray) unsafe.Pointer {
	return C.wrap_counting_release((*C.struct_ArrowArray)(unsafe.Pointer(arr)))
}

func getCountingReleaseCount(cr unsafe.Pointer) int {
	return int(C.get_counting_release_count(cr))
}

func freeCountingRelease(cr unsafe.Pointer) {
	C.free(cr)
}

func setupSingleArrayStream(arr *CArrowArray, sc *CArrowSchema, out *CArrowArrayStream) unsafe.Pointer {
	return C.setup_single_array_stream((*C.struct_ArrowArray)(unsafe.Pointer(arr)), (*C.struct_ArrowSchema)(unsafe.Pointer(sc)), (*C.struct_ArrowArrayStream)(unsafe.Pointer(out)))
}

func getSingleArrayStreamReleaseCount(state unsafe.Pointer) int {
	return int(C.get_single_array_stream_release_count(state))
}

func freeSingleArrayStreamState(state unsafe.Pointer) {
	C.free(state)
}

// setupCountingStream moves inner into a counting wrapper written to out.
// failSchema makes get_schema fail; get_next fails once failNextAt batches
// have been handed out (-1 never fails). Free the state with C.free.
func setupCountingStream(inner *CArrowArrayStream, failSchema bool, failNextAt int, out *CArrowArrayStream) unsafe.Pointer {
	fs := 0
	if failSchema {
		fs = 1
	}
	return C.setup_counting_stream((*C.struct_ArrowArrayStream)(unsafe.Pointer(inner)), C.int(fs), C.int(failNextAt), (*C.struct_ArrowArrayStream)(unsafe.Pointer(out)))
}

// countingStreamCounts returns how many times the stream release callback
// ran, how many batches get_next handed out, and how many of those batches
// had their release callback run.
func countingStreamCounts(state unsafe.Pointer) (streamReleases, batchesOut, batchReleases int) {
	var sr, bo, br C.int
	C.get_counting_stream_counts(state, &sr, &bo, &br)
	return int(sr), int(bo), int(br)
}

func freeCountingStream(state unsafe.Pointer) {
	C.free(state)
}

func testBitmap() unsafe.Pointer {
	p := C.malloc(1)
	const twoValidRows = 0b11
	*(*byte)(p) = twoValidRows
	return p
}

func freeTestBitmap(p unsafe.Pointer) {
	C.free(p)
}
