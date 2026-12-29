package wire

import (
	"encoding/binary"
	"testing"
)

func TestDecodeRowDescAndDataRow(t *testing.T) {
	// RowDescription ('T'): 2 columns ("id", "total")
	var td []byte
	td = binary.BigEndian.AppendUint16(td, 2)
	td = append(td, "id\x00"...)
	td = append(td, make([]byte, 18)...)
	td = append(td, "total\x00"...)
	td = append(td, make([]byte, 18)...)

	cols, err := DecodeRowDescColumns(td)
	if err != nil {
		t.Fatalf("DecodeRowDescColumns: %v", err)
	}
	if len(cols) != 2 || cols[0] != "id" || cols[1] != "total" {
		t.Fatalf("unexpected cols: %v", cols)
	}

	// DataRow ('D'): ("42", NULL)
	var dr []byte
	dr = binary.BigEndian.AppendUint16(dr, 2)
	dr = binary.BigEndian.AppendUint32(dr, 2)
	dr = append(dr, "42"...)
	dr = binary.BigEndian.AppendUint32(dr, 0xFFFFFFFF) // -1 = NULL

	vals, nulls, err := DecodeDataRowValues(dr)
	if err != nil {
		t.Fatalf("DecodeDataRowValues: %v", err)
	}
	if vals[0] != "42" || nulls[0] || !nulls[1] {
		t.Fatalf("unexpected row: vals=%v nulls=%v", vals, nulls)
	}
}

