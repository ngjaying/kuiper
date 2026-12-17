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
	"fmt"
	"io"

	"github.com/lf-edge/ekuiper/contract/v2/api"
	"github.com/parquet-go/parquet-go"

	"github.com/lf-edge/ekuiper/v2/pkg/cast"
	"github.com/lf-edge/ekuiper/v2/pkg/message"
)

// DefaultMaxRowsPerRowGroup bounds the rows buffered in memory before a row
// group is written to the destination.
const DefaultMaxRowsPerRowGroup int64 = 10000

// ParquetWriter encodes records into a Parquet container.
//
// New starts a container in an internal buffer, and Flush returns it as one
// complete Parquet file. NewWithWriter starts a container written directly to
// a destination such as a file: row groups are written as they fill, and Flush
// writes the footer and returns no bytes. Complete files must not be
// concatenated to append more rows.
//
// The schema is inferred from the first non-empty record and kept for every
// following container, so all of them share it. Records are checked against
// the schema before they are written.
type ParquetWriter struct {
	maxRows int64
	schema  *recordSchema

	out io.Writer
	// buf is the destination in buffer mode, nil when writing to an external writer.
	buf *bytes.Buffer
	pw  *parquet.GenericWriter[map[string]any]
	// groupRows is the number of rows in the current row group.
	groupRows int64
}

func NewWriter(_ api.StreamContext, props map[string]any) (*ParquetWriter, error) {
	maxRows := DefaultMaxRowsPerRowGroup
	if v, ok := props["maxRowsPerRowGroup"]; ok {
		n, err := cast.ToInt64(v, cast.CONVERT_SAMEKIND)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("maxRowsPerRowGroup must be a positive integer, got %v", v)
		}
		maxRows = n
	}
	p := &ParquetWriter{maxRows: maxRows}
	p.reset(nil)
	return p, nil
}

func (p *ParquetWriter) Encode(ctx api.StreamContext, d any) ([]byte, error) {
	// Keep one-shot encoding independent of any active container.
	batch := &ParquetWriter{maxRows: p.maxRows}
	batch.reset(nil)
	if err := batch.Write(ctx, d); err != nil {
		return nil, err
	}
	return batch.Flush(ctx)
}

func (p *ParquetWriter) Decode(_ api.StreamContext, _ []byte) (any, error) {
	return nil, fmt.Errorf("parquet format only supports encoding")
}

// New starts a container in an internal buffer.
func (p *ParquetWriter) New(_ api.StreamContext) error {
	p.reset(nil)
	return nil
}

// NewWithWriter starts a container written to w. Flush finalizes it but does
// not close w.
func (p *ParquetWriter) NewWithWriter(_ api.StreamContext, w io.Writer) error {
	if w == nil {
		return fmt.Errorf("parquet writer destination is nil")
	}
	p.reset(w)
	return nil
}

func (p *ParquetWriter) reset(w io.Writer) {
	p.pw = nil
	p.groupRows = 0
	if w == nil {
		// A previously returned payload may still be in use by a downstream sink.
		p.buf = &bytes.Buffer{}
		p.out = p.buf
	} else {
		p.buf = nil
		p.out = w
	}
}

// Write accepts a record or a record list. Empty records are skipped. A list is
// checked as a whole before any of its records is written.
func (p *ParquetWriter) Write(ctx api.StreamContext, d any) error {
	var rows []map[string]any
	switch data := d.(type) {
	case map[string]any:
		rows = []map[string]any{data}
	case []map[string]any:
		rows = data
	default:
		return fmt.Errorf("parquet format cannot encode %T", d)
	}
	checked := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		if len(row) == 0 {
			continue
		}
		if p.schema == nil {
			s, err := inferSchema(row)
			if err != nil {
				return err
			}
			p.schema = s
		}
		r, err := p.schema.check(row)
		if err != nil {
			return err
		}
		checked = append(checked, r)
	}
	for _, row := range checked {
		if err := p.writeRow(row); err != nil {
			return err
		}
	}
	return nil
}

func (p *ParquetWriter) writeRow(row map[string]any) (err error) {
	if p.pw == nil {
		if p.out == nil {
			// The zero value writes to an internal buffer.
			p.reset(nil)
		}
		if p.maxRows <= 0 {
			p.maxRows = DefaultMaxRowsPerRowGroup
		}
		// Write each finished row group to the destination right away; callers
		// buffer the destination themselves when needed. The library disables
		// its write buffer for sizes <= 0, but treats 0 as unset, so use -1.
		config, err := parquet.NewWriterConfig(p.schema.parquet, parquet.MaxRowsPerRowGroup(p.maxRows), parquet.WriteBufferSize(-1))
		if err != nil {
			return err
		}
		p.pw = parquet.NewGenericWriter[map[string]any](p.out, config)
	}
	// The row is checked against the schema, but the library panics instead of
	// returning an error on a mismatch, so never let it crash the rule.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("parquet format fails to write record: %v", r)
		}
	}()
	// Deconstruct the row with the schema and write it with WriteRows:
	// GenericWriter.Write counts map rows twice toward the row group size.
	if _, err := p.pw.WriteRows([]parquet.Row{p.schema.parquet.Deconstruct(nil, row)}); err != nil {
		return err
	}
	// The library writes a full row group only when the next row arrives.
	// Write it now so the rows are not held in memory meanwhile.
	p.groupRows++
	if p.groupRows >= p.maxRows {
		p.groupRows = 0
		return p.pw.Flush()
	}
	return nil
}

// Flush finalizes the container. In buffer mode it returns the complete file,
// or nil if no record was written. When writing to an external writer, it
// writes the remaining rows and the footer to it and returns nil.
func (p *ParquetWriter) Flush(_ api.StreamContext) ([]byte, error) {
	pw, buf := p.pw, p.buf
	// Detach from the destination: the next container needs New or NewWithWriter.
	p.reset(nil)
	if pw == nil {
		return nil, nil
	}
	if err := pw.Close(); err != nil {
		return nil, err
	}
	if buf == nil {
		return nil, nil
	}
	return buf.Bytes(), nil
}

var (
	_ message.StreamConvertWriter = &ParquetWriter{}
	_ message.Converter           = &ParquetWriter{}
)
