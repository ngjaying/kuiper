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

package file

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/lf-edge/ekuiper/contract/v2/api"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/lf-edge/ekuiper/v2/internal/compressor"
	"github.com/lf-edge/ekuiper/v2/internal/conf"
	_ "github.com/lf-edge/ekuiper/v2/internal/converter"
	"github.com/lf-edge/ekuiper/v2/internal/topo/topotest/mockclock"
	"github.com/lf-edge/ekuiper/v2/internal/xsql"
	mockContext "github.com/lf-edge/ekuiper/v2/pkg/mock/context"
)

func TestParquetSinkProvision(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	for _, tt := range []struct {
		name  string
		props map[string]any
		err   string
	}{
		{"valid", map[string]any{"fileType": "parquet", "format": "parquet"}, ""},
		{"format required", map[string]any{"fileType": "parquet"}, "format must be parquet when fileType is parquet"},
		{"other format", map[string]any{"fileType": "parquet", "format": "json"}, "format must be parquet when fileType is parquet"},
		{"data template", map[string]any{"fileType": "parquet", "format": "parquet", "dataTemplate": "{{.a}}"}, "dataTemplate is not supported when fileType is parquet"},
		{"row group size", map[string]any{"fileType": "parquet", "format": "parquet", "maxRowsPerRowGroup": 0}, "maxRowsPerRowGroup must be a positive integer"},
		{"unknown file type", map[string]any{"fileType": "avro", "format": "parquet"}, "fileType must be one of json, csv, lines or parquet"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &fileSink{}
			err := s.Provision(ctx, tt.props)
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			tc, ok := s.AsTupleCollector()
			require.True(t, ok)
			require.IsType(t, &tupleFileSink{}, tc)
		})
	}
	s := &fileSink{}
	require.NoError(t, s.Provision(ctx, map[string]any{"fileType": "lines"}))
	_, ok := s.AsTupleCollector()
	require.False(t, ok)
}

func TestParquetSinkRolling(t *testing.T) {
	conf.IsTesting = true
	ctx := mockContext.NewMockContext("rule", "parquetRolling")
	for _, tt := range []struct {
		name     string
		props    map[string]any
		compress string
	}{
		{"count", map[string]any{"rollingCount": 2}, ""},
		{"size", map[string]any{"rollingCount": 0, "rollingSize": 1, "maxRowsPerRowGroup": 1}, ""},
		{"gzip", map[string]any{"rollingCount": 2, "compression": GZIP}, GZIP},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fname := fmt.Sprintf("test_parquet_%s.parquet", tt.name)
			props := map[string]any{
				"path":               fname,
				"fileType":           "parquet",
				"format":             "parquet",
				"rollingNamePattern": "suffix",
				"checkInterval":      0,
			}
			for k, v := range tt.props {
				props[k] = v
			}
			files := collectParquet(t, ctx, fname, props, func(s *tupleFileSink, c *clock.Mock) {
				// The size case rolls after every collect, the others after two.
				for i := range 4 {
					c.Add(10 * time.Millisecond)
					require.NoError(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"id": int64(i), "name": fmt.Sprintf("n%d", i), "v": 1.5}}))
				}
			})
			rows := readParquetFiles(t, files, tt.compress)
			if tt.name == "size" {
				require.Len(t, files, 4)
			} else {
				require.Len(t, files, 2)
			}
			require.Len(t, rows, 4)
			for i, r := range rows {
				require.Equal(t, map[string]any{"id": int64(i), "name": fmt.Sprintf("n%d", i), "v": 1.5}, r)
			}
		})
	}
}

func TestParquetSinkCollectList(t *testing.T) {
	conf.IsTesting = true
	ctx := mockContext.NewMockContext("rule", "parquetList")
	fname := "test_parquet_list.parquet"
	props := map[string]any{"path": fname, "fileType": "parquet", "format": "parquet", "rollingNamePattern": "suffix", "rollingCount": 0, "rollingInterval": 1000, "checkInterval": 0}
	files := collectParquet(t, ctx, fname, props, func(s *tupleFileSink, c *clock.Mock) {
		c.Add(10 * time.Millisecond)
		list := &xsql.TransformedTupleList{Content: []api.MessageTuple{
			&xsql.Tuple{Message: map[string]any{"id": int64(1), "tags": []any{"a", "b"}, "nested": map[string]any{"x": 1.5}}},
			&xsql.Tuple{Message: map[string]any{"id": int64(2), "nested": map[string]any{"x": 3}}},
		}}
		require.NoError(t, s.CollectList(ctx, list))
		// Integral floats fit the int64 column; integers are widened to double.
		require.NoError(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"id": 3.0}}))
	})
	require.Len(t, files, 1)
	require.Equal(t, []map[string]any{
		// Read back with the file schema, lists keep the Parquet LIST layout.
		{"id": int64(1), "tags": map[string]any{"list": []any{map[string]any{"element": "a"}, map[string]any{"element": "b"}}}, "nested": map[string]any{"x": 1.5}},
		{"id": int64(2), "tags": nil, "nested": map[string]any{"x": 3.0}},
		{"id": int64(3), "tags": nil, "nested": nil},
	}, readParquetFiles(t, files, ""))
}

func TestParquetSinkRejectedRecord(t *testing.T) {
	conf.IsTesting = true
	ctx := mockContext.NewMockContext("rule", "parquetReject")
	fname := "test_parquet_reject.parquet"
	props := map[string]any{"path": fname, "fileType": "parquet", "format": "parquet", "rollingNamePattern": "suffix", "rollingCount": 10, "checkInterval": 0}
	files := collectParquet(t, ctx, fname, props, func(s *tupleFileSink, c *clock.Mock) {
		c.Add(10 * time.Millisecond)
		require.NoError(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"id": int64(1)}}))
		require.ErrorContains(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"id": "one"}}), "field id: expect int64 but got string")
		require.ErrorContains(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"other": int64(1)}}), "field other is not in the parquet schema")
		require.NoError(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"id": int64(2)}}))
	})
	require.Len(t, files, 1)
	require.Equal(t, []map[string]any{{"id": int64(1)}, {"id": int64(2)}}, readParquetFiles(t, files, ""))
}

func TestParquetSinkRollingInterval(t *testing.T) {
	conf.IsTesting = true
	ctx := mockContext.NewMockContext("rule", "parquetInterval")
	fname := "test_parquet_interval.parquet"
	props := map[string]any{"path": fname, "fileType": "parquet", "format": "parquet", "rollingNamePattern": "suffix", "rollingCount": 0, "rollingInterval": 1000, "checkInterval": 500}
	files := collectParquet(t, ctx, fname, props, func(s *tupleFileSink, c *clock.Mock) {
		for i := range 4 {
			c.Add(450 * time.Millisecond)
			require.NoError(t, s.Collect(ctx, &xsql.Tuple{Message: map[string]any{"id": int64(i)}}))
		}
	})
	require.Greater(t, len(files), 1)
	require.Equal(t, []map[string]any{{"id": int64(0)}, {"id": int64(1)}, {"id": int64(2)}, {"id": int64(3)}}, readParquetFiles(t, files, ""))
}

// collectParquet provisions the sink, runs collect and closes the sink. It
// returns the written files, sorted by the timestamp suffix.
func collectParquet(t *testing.T, ctx api.StreamContext, fname string, props map[string]any, collect func(*tupleFileSink, *clock.Mock)) []string {
	t.Helper()
	pattern := fmt.Sprintf("%s-*%s", fname[:len(fname)-len(filepath.Ext(fname))], filepath.Ext(fname))
	removeFiles(t, pattern)
	t.Cleanup(func() { removeFiles(t, pattern) })

	mockclock.ResetClock(10)
	s := &fileSink{}
	require.NoError(t, s.Provision(ctx, props))
	tc, ok := s.AsTupleCollector()
	require.True(t, ok)
	require.NoError(t, tc.Connect(ctx, func(string, string) {}))
	collect(tc.(*tupleFileSink), mockclock.GetMockClock())
	require.NoError(t, tc.Close(ctx))

	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	sort.Slice(files, func(i, j int) bool {
		if len(files[i]) != len(files[j]) {
			return len(files[i]) < len(files[j])
		}
		return files[i] < files[j]
	})
	return files
}

func removeFiles(t *testing.T, pattern string) {
	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	for _, f := range files {
		require.NoError(t, os.Remove(f))
	}
}

func readParquetFiles(t *testing.T, files []string, compress string) []map[string]any {
	t.Helper()
	var result []map[string]any
	for _, fn := range files {
		content, err := os.ReadFile(fn)
		require.NoError(t, err)
		if compress != "" {
			d, err := compressor.GetDecompressor(compress)
			require.NoError(t, err)
			content, err = d.Decompress(content)
			require.NoError(t, err)
		}
		f, err := parquet.OpenFile(bytes.NewReader(content), int64(len(content)))
		require.NoError(t, err, fn)
		for _, group := range f.RowGroups() {
			rows := group.Rows()
			buf := make([]parquet.Row, group.NumRows())
			n, _ := rows.ReadRows(buf)
			require.Equal(t, int(group.NumRows()), n)
			for _, row := range buf {
				m := make(map[string]any)
				require.NoError(t, f.Schema().Reconstruct(&m, row))
				result = append(result, m)
			}
			require.NoError(t, rows.Close())
		}
	}
	return result
}
