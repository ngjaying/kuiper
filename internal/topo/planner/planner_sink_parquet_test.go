// Copyright 2025 EMQ Technologies Co., Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build parquet || full

package planner

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	_ "github.com/lf-edge/ekuiper/v2/internal/converter"
	"github.com/lf-edge/ekuiper/v2/internal/pkg/def"
	"github.com/lf-edge/ekuiper/v2/internal/pkg/store"
	"github.com/lf-edge/ekuiper/v2/internal/xsql"
	"github.com/lf-edge/ekuiper/v2/pkg/ast"
)

func TestPlanParquetFileSink(t *testing.T) {
	kv, err := store.GetKV("stream")
	require.NoError(t, err)
	s, err := json.Marshal(&xsql.StreamInfo{
		StreamType: ast.TypeStream,
		Statement:  `CREATE STREAM parquetSrc () WITH (DATASOURCE="parquetSrc", TYPE="memory", FORMAT="json")`,
	})
	require.NoError(t, err)
	require.NoError(t, kv.Set("parquetSrc", string(s)))

	for _, tt := range []struct {
		name  string
		props map[string]any
		edges map[string][]any
	}{
		{
			name:  "parquet",
			props: map[string]any{"path": "out.parquet", "fileType": "parquet", "format": "parquet"},
			// No encode op: the sink receives tuples.
			edges: map[string][]any{
				"op_file_0_0_transform": {"sink_file_0"},
			},
		},
		{
			name:  "lines",
			props: map[string]any{"path": "out.log", "fileType": "lines"},
			edges: map[string][]any{
				"op_file_0_0_transform": {"op_file_0_1_encode"},
				"op_file_0_1_encode":    {"sink_file_0"},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rule := def.GetDefaultRule("parquet_"+tt.name, "SELECT * FROM parquetSrc")
			rule.Actions = []map[string]any{{"file": tt.props}}
			tp, err := Plan(rule)
			require.NoError(t, err)
			edges := tp.GetTopo().Edges
			for from, to := range tt.edges {
				require.Equal(t, to, edges[from], from)
			}
			_, hasEncode := edges["op_file_0_1_encode"]
			require.Equal(t, len(tt.edges) == 2, hasEncode)
		})
	}
}
