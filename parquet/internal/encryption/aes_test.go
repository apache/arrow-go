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

package encryption

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type failingRandomReader struct {
	err error
}

func (r failingRandomReader) Read([]byte) (int, error) { return 0, r.err }

func TestAESEncryptRejectsNonceGenerationFailure(t *testing.T) {
	originalReadRandom := readRandom
	t.Cleanup(func() { readRandom = originalReadRandom })
	failingReader := failingRandomReader{err: errors.New("entropy unavailable")}
	readRandom = failingReader.Read

	for _, tc := range []struct {
		name string
		alg  parquet.Cipher
	}{
		{name: "GCM", alg: parquet.AesGcm},
		{name: "CTR", alg: parquet.AesCtr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encryptor := NewAesEncryptor(tc.alg, false)
			require.PanicsWithError(t,
				"parquet: failed to generate encryption nonce: entropy unavailable",
				func() { encryptor.Encrypt(&bytes.Buffer{}, []byte("data"), make([]byte, 16), nil) })
		})
	}
}

func TestAESDecryptRejectsMalformedCiphertext(t *testing.T) {
	decryptor := newAesDecryptor(parquet.AesGcm, false)
	key := make([]byte, 16)

	tests := map[string][]byte{
		"missing length": nil,
		"short length":   {0x01, 0x02, 0x03},
		"short payload":  framedCiphertext(NonceLength, NonceLength),
		"truncated":      framedCiphertext(NonceLength+GcmTagLength, 1),
		"trailing data":  framedCiphertext(NonceLength+GcmTagLength, NonceLength+GcmTagLength+1),
		"invalid tag":    framedCiphertext(NonceLength+GcmTagLength, NonceLength+GcmTagLength),
	}

	for name, ciphertext := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := decryptor.Decrypt(ciphertext, key, nil)
			assert.Error(t, err)
		})
	}
}

func TestAESDecryptFromValidatesLengthBeforeAllocation(t *testing.T) {
	decryptor := newAesDecryptor(parquet.AesGcm, false)
	key := make([]byte, 16)

	t.Run("exceeds limit", func(t *testing.T) {
		var input [4]byte
		binary.LittleEndian.PutUint32(input[:], 1<<30)
		_, err := decryptor.DecryptFrom(bytes.NewReader(input[:]), key, nil, 1024)
		assert.ErrorContains(t, err, "exceeds limit")
	})

	t.Run("short payload", func(t *testing.T) {
		input := framedCiphertext(NonceLength, NonceLength)
		_, err := decryptor.DecryptFrom(bytes.NewReader(input), key, nil, 1024)
		assert.ErrorContains(t, err, "smaller than minimum")
	})

	t.Run("truncated payload", func(t *testing.T) {
		input := framedCiphertext(NonceLength+GcmTagLength, 1)
		_, err := decryptor.DecryptFrom(bytes.NewReader(input), key, nil, 1024)
		assert.ErrorContains(t, err, "reading encrypted payload")
	})
}

func framedCiphertext(declared, actual int) []byte {
	data := make([]byte, bufferSizeLength+actual)
	binary.LittleEndian.PutUint32(data, uint32(declared))
	return data
}

func TestGetColumnMetaDecryptorRejectsEmptyCryptoMetadata(t *testing.T) {
	props := parquet.NewFileDecryptionProperties(parquet.WithFooterKey("0123456789abcdef"))
	fd := NewFileDecryptor(props, "file-aad", parquet.AesGcm, "", memory.DefaultAllocator)
	dec, err := GetColumnMetaDecryptor(&format.ColumnCryptoMetaData{}, fd)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	assert.Nil(t, dec)
}

func TestFileDecryptorIsolatesAadAcrossCallers(t *testing.T) {
	footerKey := "0123456789abcdef"
	colKey := "fedcba9876543210"
	fileAad := "file-aad"

	encrypt := func(key, aad string, payload []byte) []byte {
		var buf bytes.Buffer
		NewAesEncryptor(parquet.AesGcm, false).Encrypt(&buf, payload, []byte(key), []byte(aad))
		return buf.Bytes()
	}

	props := parquet.NewFileDecryptionProperties(
		parquet.WithFooterKey(footerKey),
		parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
			"col_a": parquet.NewColumnDecryptionProperties("col_a", parquet.WithDecryptKey(colKey)),
		}),
	)
	fd := NewFileDecryptor(props, fileAad, parquet.AesGcm, "", memory.DefaultAllocator)

	// Footer decryptor calls must honor their AAD argument even after another
	// footer decryptor has been cached, and must not share mutable AAD state.
	_ = fd.GetFooterDecryptor()
	aad1 := CreateModuleAad(fileAad, DataPageModule, 0, 0, 0)
	aad2 := CreateModuleAad(fileAad, DataPageModule, 0, 1, 0)
	d1 := fd.GetFooterDecryptorForColumnData(aad1)
	d2 := fd.GetFooterDecryptorForColumnData(aad2)

	ct1 := encrypt(footerKey, aad1, []byte("col0-payload"))
	ct2 := encrypt(footerKey, aad2, []byte("col1-payload"))
	got1, err := d1.Decrypt(ct1)
	require.NoError(t, err)
	assert.Equal(t, []byte("col0-payload"), got1)
	got2, err := d2.Decrypt(ct2)
	require.NoError(t, err)
	assert.Equal(t, []byte("col1-payload"), got2)

	// Per-column decryptor calls for different row groups must not share mutable AAD state.
	colAad0 := CreateModuleAad(fileAad, ColumnMetaModule, 0, 0, -1)
	colAad1 := CreateModuleAad(fileAad, ColumnMetaModule, 1, 0, -1)
	cd0, err := fd.GetColumnMetaDecryptor("col_a", "", colAad0)
	require.NoError(t, err)
	cd1, err := fd.GetColumnMetaDecryptor("col_a", "", colAad1)
	require.NoError(t, err)

	colCt0 := encrypt(colKey, colAad0, []byte("rg0-meta"))
	colCt1 := encrypt(colKey, colAad1, []byte("rg1-meta"))
	gotCol0, err := cd0.Decrypt(colCt0)
	require.NoError(t, err)
	assert.Equal(t, []byte("rg0-meta"), gotCol0)
	gotCol1, err := cd1.Decrypt(colCt1)
	require.NoError(t, err)
	assert.Equal(t, []byte("rg1-meta"), gotCol1)
}

func TestFileDecryptorConcurrentAccess(t *testing.T) {
	footerKey := "0123456789abcdef"
	colKey := "fedcba9876543210"
	fileAad := "file-aad"

	props := parquet.NewFileDecryptionProperties(
		parquet.WithFooterKey(footerKey),
		parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
			"c0": parquet.NewColumnDecryptionProperties("c0", parquet.WithDecryptKey(colKey)),
			"c1": parquet.NewColumnDecryptionProperties("c1", parquet.WithDecryptKey(colKey)),
		}),
	)
	fd := NewFileDecryptor(props, fileAad, parquet.AesGcm, "", memory.DefaultAllocator)

	const workers = 8
	const iters = 32
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)

	for w := range workers {
		aad := CreateModuleAad(fileAad, DataPageModule, int16(w/2), int16(w), 0)
		var buf bytes.Buffer
		NewAesEncryptor(parquet.AesGcm, false).Encrypt(&buf, []byte("footer-data"), []byte(footerKey), []byte(aad))
		ct := buf.Bytes()

		wg.Add(1)
		go func(aad string, ct []byte) {
			defer wg.Done()
			dec := fd.GetFooterDecryptorForColumnData(aad)
			for range iters {
				dec.UpdateAad(aad)
				plain, err := dec.Decrypt(ct)
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(plain, []byte("footer-data")) {
					errCh <- errors.New("unexpected plaintext")
					return
				}
			}
		}(aad, ct)

		colName := "c0"
		if w%2 == 1 {
			colName = "c1"
		}
		var colBuf bytes.Buffer
		NewAesEncryptor(parquet.AesGcm, false).Encrypt(&colBuf, []byte("col-data"), []byte(colKey), []byte(aad))
		colCt := colBuf.Bytes()

		wg.Add(1)
		go func(colName, aad string, ct []byte) {
			defer wg.Done()
			dec, err := fd.GetColumnDataDecryptor(colName, "", aad)
			if err != nil {
				errCh <- err
				return
			}
			for range iters {
				dec.UpdateAad(aad)
				plain, err := dec.Decrypt(ct)
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(plain, []byte("col-data")) {
					errCh <- errors.New("unexpected plaintext")
					return
				}
			}
		}(colName, aad, colCt)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
}
