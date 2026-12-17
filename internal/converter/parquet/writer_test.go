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

package parquet

import (
	"bytes"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	mockContext "github.com/lf-edge/ekuiper/v2/pkg/mock/context"
)

func TestBuildParquetSchema(t *testing.T) {
	data := make(map[string]interface{})
	data["k1"] = "v1"
	data["k2"] = int64(1)
	data["k3"] = float64(3)
	data["k4"] = true
	data["k5"] = []interface{}{int64(1)}
	data["k6"] = map[string]interface{}{
		"k7": "v8",
	}
	ctx := mockContext.NewMockContext("test", "test")
	p := &ParquetWriter{}
	content, err := p.Encode(ctx, data)
	require.NoError(t, err)
	require.NotNil(t, content)
	// The low-level reader exposes Parquet's three-level LIST layout.
	data["k5"] = map[string]any{"list": []any{map[string]any{"element": int64(1)}}}
	require.Equal(t, []map[string]any{data}, readParquetRows(t, content))
}

func readParquetRows(t *testing.T, content []byte) []map[string]any {
	t.Helper()
	file, err := parquet.OpenFile(bytes.NewReader(content), int64(len(content)))
	require.NoError(t, err)
	var result []map[string]any
	for _, group := range file.RowGroups() {
		rows := group.Rows()
		for range group.NumRows() {
			values := make([]parquet.Row, 1)
			n, err := rows.ReadRows(values)
			if err != nil {
				require.ErrorIs(t, err, io.EOF)
			}
			require.Equal(t, 1, n)
			actual := make(map[string]any)
			require.NoError(t, file.Schema().Reconstruct(&actual, values[0]))
			result = append(result, actual)
		}
		require.NoError(t, rows.Close())
	}
	require.Equal(t, file.NumRows(), int64(len(result)))
	return result
}

func TestEncode(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	first := map[string]any{"id": int64(1), "value": 3.141592653589793, "name": "first", "active": true}
	second := map[string]any{"id": int64(2), "value": 2.718281828459045, "name": "second", "active": false}
	for _, tt := range []struct {
		name     string
		input    any
		expected []map[string]any
	}{
		{"single", first, []map[string]any{first}},
		{"batch", []map[string]any{first, second}, []map[string]any{first, second}},
		{"leading empty record", []map[string]any{{}, first}, []map[string]any{first}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := &ParquetWriter{}
			content, err := p.Encode(ctx, tt.input)
			require.NoError(t, err)
			require.Equal(t, tt.expected, readParquetRows(t, content))
		})
	}
}

func TestWriteBatch(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	first := map[string]any{"id": int64(1)}
	second := map[string]any{"id": int64(2)}
	third := map[string]any{"id": int64(3)}
	for _, batchFirst := range []bool{false, true} {
		name := "single record first"
		if batchFirst {
			name = "record list first"
		}
		t.Run(name, func(t *testing.T) {
			p := &ParquetWriter{}
			require.NoError(t, p.New(ctx))
			if batchFirst {
				require.NoError(t, p.Write(ctx, []map[string]any{first, second}))
			} else {
				require.NoError(t, p.Write(ctx, first))
				require.NoError(t, p.Write(ctx, second))
			}
			require.NoError(t, p.Write(ctx, third))
			content, err := p.Flush(ctx)
			require.NoError(t, err)
			require.Equal(t, []map[string]any{first, second, third}, readParquetRows(t, content))
		})
	}
}

func TestEmptyInput(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	for _, tt := range []struct {
		name  string
		input any
	}{
		{"nil map", map[string]any(nil)},
		{"empty map", map[string]any{}},
		{"nil list", []map[string]any(nil)},
		{"empty list", []map[string]any{}},
		{"empty records", []map[string]any{{}, nil}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := &ParquetWriter{}
			content, err := p.Encode(ctx, tt.input)
			require.NoError(t, err)
			require.Empty(t, content)
			require.NoError(t, p.New(ctx))
			require.NoError(t, p.Write(ctx, tt.input))
			content, err = p.Flush(ctx)
			require.NoError(t, err)
			require.Empty(t, content)
		})
	}
	p := &ParquetWriter{}
	require.NoError(t, p.New(ctx))
	content, err := p.Flush(ctx)
	require.NoError(t, err)
	require.Empty(t, content)
}

func TestFlushPayloadOwnership(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	p := &ParquetWriter{}
	first := map[string]any{"id": int64(1), "name": "first"}
	second := map[string]any{"id": int64(2), "name": "a different second payload"}
	require.NoError(t, p.New(ctx))
	require.NoError(t, p.Write(ctx, first))
	content, err := p.Flush(ctx)
	require.NoError(t, err)
	saved := bytes.Clone(content)
	require.NoError(t, p.New(ctx))
	require.NoError(t, p.Write(ctx, second))
	next, err := p.Flush(ctx)
	require.NoError(t, err)
	require.Equal(t, saved, content)
	require.Equal(t, []map[string]any{first}, readParquetRows(t, content))
	require.Equal(t, []map[string]any{second}, readParquetRows(t, next))
}

func TestUnsupportedInput(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	for _, tt := range []struct {
		name  string
		input any
	}{
		{"scalar", "record"},
		{"unsupported value", map[string]any{"value": make(chan int)}},
		{"unknown null type", map[string]any{"value": nil}},
		{"unsupported nested value", map[string]any{"nested": map[string]any{"value": make(chan int)}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := &ParquetWriter{}
			_, err := p.Encode(ctx, tt.input)
			require.Error(t, err)
			require.NoError(t, p.New(ctx))
			require.Error(t, p.Write(ctx, tt.input))
		})
	}
	p := &ParquetWriter{}
	_, err := p.Decode(ctx, nil)
	require.ErrorContains(t, err, "only supports encoding")
}

func TestStreamToWriter(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	p, err := NewWriter(ctx, map[string]any{"maxRowsPerRowGroup": 2})
	require.NoError(t, err)
	dest := &bytes.Buffer{}
	require.NoError(t, p.NewWithWriter(ctx, dest))
	require.NoError(t, p.Write(ctx, map[string]any{"id": int64(1)}))
	// The header and rows stay buffered until the row group is full.
	require.Zero(t, dest.Len())
	require.NoError(t, p.Write(ctx, map[string]any{"id": int64(2)}))
	written := dest.Len()
	require.Positive(t, written, "a full row group is written to the destination")
	require.NoError(t, p.Write(ctx, []map[string]any{{"id": int64(3)}}))
	content, err := p.Flush(ctx)
	require.NoError(t, err)
	require.Nil(t, content, "an external destination receives the footer, no bytes are returned")
	require.Greater(t, dest.Len(), written)
	require.Equal(t, []map[string]any{{"id": int64(1)}, {"id": int64(2)}, {"id": int64(3)}}, readParquetRows(t, dest.Bytes()))

	file, err := parquet.OpenFile(bytes.NewReader(dest.Bytes()), int64(dest.Len()))
	require.NoError(t, err)
	require.Len(t, file.RowGroups(), 2)
}

func TestSchemaKeptAcrossContainers(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	p, err := NewWriter(ctx, nil)
	require.NoError(t, err)
	first := &bytes.Buffer{}
	require.NoError(t, p.NewWithWriter(ctx, first))
	require.NoError(t, p.Write(ctx, map[string]any{"id": int64(1), "name": "a"}))
	_, err = p.Flush(ctx)
	require.NoError(t, err)

	second := &bytes.Buffer{}
	require.NoError(t, p.NewWithWriter(ctx, second))
	require.ErrorContains(t, p.Write(ctx, map[string]any{"id": "x"}), "field id: expect int64 but got string")
	require.NoError(t, p.Write(ctx, map[string]any{"name": "b"}))
	_, err = p.Flush(ctx)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"id": nil, "name": "b"}}, readParquetRows(t, second.Bytes()))
}

func TestSchemaCheck(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	first := map[string]any{
		"i":      int64(1),
		"f":      1.5,
		"s":      "a",
		"b":      true,
		"l":      []any{int64(1)},
		"nested": map[string]any{"x": "y"},
	}
	for _, tt := range []struct {
		name     string
		record   map[string]any
		expected map[string]any
		err      string
	}{
		{"int to double", map[string]any{"f": 2}, map[string]any{"f": 2.0}, ""},
		{"integral float to int64", map[string]any{"i": 3.0}, map[string]any{"i": int64(3)}, ""},
		{"go int", map[string]any{"i": 4}, map[string]any{"i": int64(4)}, ""},
		{"null values", map[string]any{"i": nil, "zz": nil}, map[string]any{}, ""},
		{"fractional float to int64", map[string]any{"i": 3.5}, nil, "field i: expect int64 but got float64"},
		{"string to bool", map[string]any{"b": "true"}, nil, "field b: expect boolean but got string"},
		{"extra field", map[string]any{"zz": 1}, nil, "field zz is not in the parquet schema"},
		{"nested extra field", map[string]any{"nested": map[string]any{"zz": 1}}, nil, "field nested.zz is not in the parquet schema"},
		{"list element", map[string]any{"l": []any{"a"}}, nil, "field l[0]: expect int64 but got string"},
		{"null list element", map[string]any{"l": []any{nil}}, nil, "field l[0]: null list elements are not supported"},
		{"not a list", map[string]any{"l": int64(1)}, nil, "field l: expect list but got int64"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, err := inferSchema(first)
			require.NoError(t, err)
			actual, err := s.check(tt.record)
			if tt.err != "" {
				require.EqualError(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, actual)
		})
	}

	// A failed record in a list leaves the container untouched.
	p, err := NewWriter(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, p.New(ctx))
	require.NoError(t, p.Write(ctx, map[string]any{"id": int64(1)}))
	require.Error(t, p.Write(ctx, []map[string]any{{"id": int64(2)}, {"id": "x"}}))
	content, err := p.Flush(ctx)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"id": int64(1)}}, readParquetRows(t, content))
}

func TestInferSkipsNulls(t *testing.T) {
	s, err := inferSchema(map[string]any{"id": int64(1), "missing": nil, "empty": map[string]any{}, "list": []any{nil, "a"}})
	require.NoError(t, err)
	require.Len(t, s.root.fields, 2)
	require.Equal(t, kindString, s.root.fields["list"].elem.kind)
	_, err = inferSchema(map[string]any{"missing": nil})
	require.ErrorContains(t, err, "without non-null values")
}

func TestNewWriterProps(t *testing.T) {
	ctx := mockContext.NewMockContext("test", "parquet")
	p, err := NewWriter(ctx, map[string]any{"maxRowsPerRowGroup": 5})
	require.NoError(t, err)
	require.Equal(t, int64(5), p.maxRows)
	p, err = NewWriter(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, DefaultMaxRowsPerRowGroup, p.maxRows)
	for _, v := range []any{0, -1, "x"} {
		_, err = NewWriter(ctx, map[string]any{"maxRowsPerRowGroup": v})
		require.ErrorContains(t, err, "maxRowsPerRowGroup must be a positive integer")
	}
	require.Error(t, p.NewWithWriter(ctx, nil))
}
