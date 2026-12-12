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
	for _, tc := range []struct {
		name   string
		crypto *format.FileCryptoMetaData
		want   parquet.Cipher
	}{
		{
			name: "AES_GCM_V1",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{AES_GCM_V1: &format.AesGcmV1{AadFileUnique: []byte("unique01")}},
				KeyMetadata:         []byte("kf"),
			},
			want: parquet.AesGcm,
		},
		{
			name: "AES_GCM_CTR_V1",
			crypto: &format.FileCryptoMetaData{
				EncryptionAlgorithm: &format.EncryptionAlgorithm{AES_GCM_CTR_V1: &format.AesGcmCtrV1{AadFileUnique: []byte("unique02")}},
				KeyMetadata:         []byte("kf"),
			},
			want: parquet.AesCtr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := thrift.NewThriftSerializer().Serialize(tc.crypto, &buf, nil)
			require.NoError(t, err)

			fcm, err := NewFileCryptoMetaData(buf.Bytes())
			require.NoError(t, err)
			assert.Equal(t, []byte("kf"), fcm.KeyMetadata())

			algo, err := fcm.EncryptionAlgorithmChecked()
			require.NoError(t, err)
			assert.Equal(t, tc.want, algo.Algo)
			assert.False(t, algo.Aad.SupplyAadPrefix)
			assert.Equal(t, algo, fcm.EncryptionAlgorithm())
		})
	}

	t.Run("empty EncryptionAlgorithm union on wire", func(t *testing.T) {
		// Thrift compact encoding: field 1 (encryption_algorithm: struct) = empty struct.
		fcm, err := NewFileCryptoMetaData([]byte{0x1c, 0x00, 0x00})
		require.NoError(t, err)
		assert.Equal(t, parquet.Algorithm{}, fcm.EncryptionAlgorithm())
		_, err = fcm.EncryptionAlgorithmChecked()
		require.ErrorContains(t, err, "unsupported or missing encryption algorithm")
	})
}
