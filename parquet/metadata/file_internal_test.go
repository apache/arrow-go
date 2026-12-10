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

package metadata

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/thrift"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewFileMetaDataReturnsSchemaErrors(t *testing.T) {
	fileMeta := format.NewFileMetaData()
	var buf bytes.Buffer
	_, err := thrift.NewThriftSerializer().Serialize(fileMeta, &buf, nil)
	require.NoError(t, err)

	meta, err := NewFileMetaData(buf.Bytes(), nil)
	require.Error(t, err)
	require.Nil(t, meta)
}

func TestNewColumnChunkMetaDataReturnsErrorForMissingMetadata(t *testing.T) {
	meta, err := NewColumnChunkMetaData(&format.ColumnChunk{}, nil, nil, 0, 0, nil)
	require.EqualError(t, err, "column chunk metadata is missing")
	require.Nil(t, meta)
}

func TestFileCryptoMetaDataOptionalSupplyAadPrefix(t *testing.T) {
	boolPtr := func(v bool) *bool { return &v }

	tests := []struct {
		name            string
		crypto          *format.FileCryptoMetaData
		wantAlgo        parquet.Cipher
		wantAadUnique   []byte
		wantAadPrefix   []byte
		wantSupplyAad   bool
		wantKeyMetadata []byte
	}{
		{
			name: "AES_GCM_V1 omitted supply_aad_prefix",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{
					AES_GCM_V1: &format.AesGcmV1{
						AadFileUnique: []byte("unique01"),
					},
				},
				KeyMetadata: []byte("kf"),
			},
			wantAlgo:        parquet.AesGcm,
			wantAadUnique:   []byte("unique01"),
			wantSupplyAad:   false,
			wantKeyMetadata: []byte("kf"),
		},
		{
			name: "AES_GCM_V1 explicit true supply_aad_prefix",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{
					AES_GCM_V1: &format.AesGcmV1{
						AadFileUnique:   []byte("unique02"),
						SupplyAadPrefix: boolPtr(true),
					},
				},
			},
			wantAlgo:      parquet.AesGcm,
			wantAadUnique: []byte("unique02"),
			wantSupplyAad: true,
		},
		{
			name: "AES_GCM_V1 explicit false supply_aad_prefix",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{
					AES_GCM_V1: &format.AesGcmV1{
						AadPrefix:       []byte("prefix"),
						AadFileUnique:   []byte("unique03"),
						SupplyAadPrefix: boolPtr(false),
					},
				},
			},
			wantAlgo:      parquet.AesGcm,
			wantAadPrefix: []byte("prefix"),
			wantAadUnique: []byte("unique03"),
			wantSupplyAad: false,
		},
		{
			name: "AES_GCM_CTR_V1 omitted supply_aad_prefix",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{
					AES_GCM_CTR_V1: &format.AesGcmCtrV1{
						AadFileUnique: []byte("unique04"),
					},
				},
				KeyMetadata: []byte("kf-ctr"),
			},
			wantAlgo:        parquet.AesCtr,
			wantAadUnique:   []byte("unique04"),
			wantSupplyAad:   false,
			wantKeyMetadata: []byte("kf-ctr"),
		},
		{
			name: "AES_GCM_CTR_V1 explicit true supply_aad_prefix",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{
					AES_GCM_CTR_V1: &format.AesGcmCtrV1{
						AadFileUnique:   []byte("unique05"),
						SupplyAadPrefix: boolPtr(true),
					},
				},
			},
			wantAlgo:      parquet.AesCtr,
			wantAadUnique: []byte("unique05"),
			wantSupplyAad: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := thrift.NewThriftSerializer().Serialize(tc.crypto, &buf, nil)
			require.NoError(t, err)

			fcm, err := NewFileCryptoMetaData(buf.Bytes())
			require.NoError(t, err)
			assert.Equal(t, buf.Len(), fcm.Len())
			assert.Equal(t, tc.wantKeyMetadata, fcm.KeyMetadata())

			var algo parquet.Algorithm
			require.NotPanics(t, func() {
				algo = fcm.EncryptionAlgorithm()
			})
			assert.Equal(t, tc.wantAlgo, algo.Algo)
			assert.Equal(t, tc.wantAadUnique, algo.Aad.AadFileUnique)
			assert.Equal(t, tc.wantAadPrefix, algo.Aad.AadPrefix)
			assert.Equal(t, tc.wantSupplyAad, algo.Aad.SupplyAadPrefix)
		})
	}

	t.Run("empty EncryptionAlgorithm union on wire does not panic", func(t *testing.T) {
		// Thrift compact encoding of FileCryptoMetaData with field 1
		// (encryption_algorithm: struct) containing an empty union (STOP).
		raw := []byte{0x1c, 0x00, 0x00}
		fcm, err := NewFileCryptoMetaData(raw)
		require.NoError(t, err)
		assert.Equal(t, len(raw), fcm.Len())
		assert.NotPanics(t, func() {
			assert.Equal(t, parquet.Algorithm{}, fcm.EncryptionAlgorithm())
		})
	})

	t.Run("zero-value FileCryptoMetadata does not panic", func(t *testing.T) {
		var zero FileCryptoMetadata
		assert.NotPanics(t, func() {
			assert.Nil(t, zero.KeyMetadata())
			assert.Equal(t, parquet.Algorithm{}, zero.EncryptionAlgorithm())
		})
	})
}
