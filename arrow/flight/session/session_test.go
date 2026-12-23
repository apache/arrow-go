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

package session

import (
	"fmt"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestServerSessionClonesOptionValues(t *testing.T) {
	session := serverSession{options: make(map[string]*flight.SessionOptionValue)}
	values, err := flight.NewSessionOptionValues(map[string]any{"key": []string{"original"}})
	require.NoError(t, err)
	value := values["key"]

	session.SetSessionOption("key", value)
	value.GetStringListValue().Values[0] = "modified input"
	assert.Equal(t, []string{"original"}, session.GetSessionOption("key").GetStringListValue().GetValues())

	got := session.GetSessionOption("key")
	got.GetStringListValue().Values[0] = "modified output"
	assert.Equal(t, []string{"original"}, session.GetSessionOption("key").GetStringListValue().GetValues())
}

func TestServerSessionGetSessionOptionsConcurrent(t *testing.T) {
	session := serverSession{options: make(map[string]*flight.SessionOptionValue)}
	values, err := flight.NewSessionOptionValues(map[string]any{"v": "x"})
	require.NoError(t, err)

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("k-%d-%d", id, i%8)
				session.SetSessionOption(key, values["v"])
				session.EraseSessionOption(key)
			}
		}(g)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = session.GetSessionOptions()
			}
		}()
	}
	wg.Wait()
}
