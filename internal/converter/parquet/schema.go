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
	"fmt"
	"math"

	"github.com/parquet-go/parquet-go"
)

type kind int

const (
	kindString kind = iota
	kindInt64
	kindDouble
	kindBool
	kindList
	kindGroup
)

func (k kind) String() string {
	switch k {
	case kindString:
		return "string"
	case kindInt64:
		return "int64"
	case kindDouble:
		return "double"
	case kindBool:
		return "boolean"
	case kindList:
		return "list"
	case kindGroup:
		return "struct"
	}
	return "unknown"
}

// field is the type of a value. Lists have elem, groups have fields.
type field struct {
	kind   kind
	elem   *field
	fields map[string]*field
}

// recordSchema is the schema of a record and its Parquet representation.
type recordSchema struct {
	root    *field
	parquet *parquet.Schema
}

// inferSchema infers the schema from a record. Every column is optional, so
// later records may omit fields or set them to null. Fields that are null or
// empty in this record have no type to infer from and are left out.
func inferSchema(record map[string]any) (*recordSchema, error) {
	root, err := inferGroup(record)
	if err != nil {
		return nil, err
	}
	if len(root.fields) == 0 {
		return nil, fmt.Errorf("cannot infer parquet schema from a record without non-null values")
	}
	return &recordSchema{root: root, parquet: parquet.NewSchema("record", root.group())}, nil
}

func inferGroup(m map[string]any) (*field, error) {
	f := &field{kind: kindGroup, fields: make(map[string]*field, len(m))}
	for k, v := range m {
		if k == "" {
			return nil, fmt.Errorf("unsupported empty parquet field name")
		}
		sub, err := inferField(v)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", k, err)
		}
		if sub != nil {
			f.fields[k] = sub
		}
	}
	return f, nil
}

// inferField returns nil when the type cannot be decided from the value.
func inferField(v any) (*field, error) {
	switch d := v.(type) {
	case nil:
		return nil, nil
	case string:
		return &field{kind: kindString}, nil
	case int, int8, int16, int32, int64, uint8, uint16, uint32:
		return &field{kind: kindInt64}, nil
	case float32, float64:
		return &field{kind: kindDouble}, nil
	case bool:
		return &field{kind: kindBool}, nil
	case []any:
		// An empty list or a list of nulls has no element type; default to string.
		elem := &field{kind: kindString}
		for _, e := range d {
			ef, err := inferField(e)
			if err != nil {
				return nil, err
			}
			if ef != nil {
				elem = ef
				break
			}
		}
		return &field{kind: kindList, elem: elem}, nil
	case map[string]any:
		g, err := inferGroup(d)
		if err != nil {
			return nil, err
		}
		if len(g.fields) == 0 {
			return nil, nil
		}
		return g, nil
	}
	return nil, fmt.Errorf("unsupported type %T", v)
}

// node maps the field to a Parquet node. Columns are optional. List elements
// are required: a null element is rejected by check.
func (f *field) node() parquet.Node {
	return parquet.Optional(f.required())
}

func (f *field) required() parquet.Node {
	switch f.kind {
	case kindString:
		return parquet.String()
	case kindInt64:
		return parquet.Int(64)
	case kindDouble:
		return parquet.Leaf(parquet.DoubleType)
	case kindBool:
		return parquet.Leaf(parquet.BooleanType)
	case kindList:
		return parquet.List(f.elem.required())
	default:
		return f.group()
	}
}

func (f *field) group() parquet.Group {
	g := make(parquet.Group, len(f.fields))
	for k, sub := range f.fields {
		g[k] = sub.node()
	}
	return g
}

// check validates a record against the schema and returns a copy with the
// values converted to the column types. Numbers are converted when no
// precision is lost: integers to double, and integral floats to int64.
func (s *recordSchema) check(record map[string]any) (map[string]any, error) {
	return s.root.checkGroup(record, "")
}

func (f *field) checkGroup(m map[string]any, path string) (map[string]any, error) {
	result := make(map[string]any, len(m))
	for k, v := range m {
		p := k
		if path != "" {
			p = path + "." + k
		}
		sub, ok := f.fields[k]
		if !ok {
			if v == nil {
				continue
			}
			return nil, fmt.Errorf("field %s is not in the parquet schema", p)
		}
		if v == nil {
			continue
		}
		cv, err := sub.checkValue(v, p)
		if err != nil {
			return nil, err
		}
		result[k] = cv
	}
	return result, nil
}

func (f *field) checkValue(v any, path string) (any, error) {
	switch f.kind {
	case kindString:
		if s, ok := v.(string); ok {
			return s, nil
		}
	case kindBool:
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case kindInt64:
		switch n := v.(type) {
		case int:
			return int64(n), nil
		case int8:
			return int64(n), nil
		case int16:
			return int64(n), nil
		case int32:
			return int64(n), nil
		case int64:
			return n, nil
		case uint8:
			return int64(n), nil
		case uint16:
			return int64(n), nil
		case uint32:
			return int64(n), nil
		case float32:
			if i, ok := integral(float64(n)); ok {
				return i, nil
			}
		case float64:
			if i, ok := integral(n); ok {
				return i, nil
			}
		}
	case kindDouble:
		switch n := v.(type) {
		case float64:
			return n, nil
		case float32:
			return float64(n), nil
		case int:
			return float64(n), nil
		case int8:
			return float64(n), nil
		case int16:
			return float64(n), nil
		case int32:
			return float64(n), nil
		case int64:
			return float64(n), nil
		case uint8:
			return float64(n), nil
		case uint16:
			return float64(n), nil
		case uint32:
			return float64(n), nil
		}
	case kindList:
		if l, ok := v.([]any); ok {
			result := make([]any, len(l))
			for i, e := range l {
				ep := fmt.Sprintf("%s[%d]", path, i)
				if e == nil {
					return nil, fmt.Errorf("field %s: null list elements are not supported", ep)
				}
				ce, err := f.elem.checkValue(e, ep)
				if err != nil {
					return nil, err
				}
				result[i] = ce
			}
			return result, nil
		}
	case kindGroup:
		if m, ok := v.(map[string]any); ok {
			return f.checkGroup(m, path)
		}
	}
	return nil, fmt.Errorf("field %s: expect %s but got %T", path, f.kind, v)
}

func integral(f float64) (int64, bool) {
	if f != math.Trunc(f) || f < math.MinInt64 || f >= math.MaxInt64 {
		return 0, false
	}
	return int64(f), true
}
