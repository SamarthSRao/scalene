package wire

import (
	"encoding/binary"
	"errors"
)

var ErrMalformedRow = errors.New("wire: malformed RowDescription or DataRow")

// DecodeRowDescColumns extracts column names (lowercased/as-sent) from a RowDescription ('T') payload.
func DecodeRowDescColumns(payload []byte) ([]string, error) {
	if len(payload) < 2 {
		return nil, ErrMalformedRow
	}
	numCols := int(binary.BigEndian.Uint16(payload[:2]))
	rest := payload[2:]
	cols := make([]string, numCols)

	for i := 0; i < numCols; i++ {
		name, after, ok := readCString(rest)
		if !ok {
			return nil, ErrMalformedRow
		}
		// After column name: 4B tableOID + 2B attrNum + 4B typeOID + 2B typeSize + 4B typeMod + 2B fmtCode = 18 bytes.
		if len(after) < 18 {
			return nil, ErrMalformedRow
		}
		cols[i] = name
		rest = after[18:]
	}
	return cols, nil
}

// DecodeDataRowValues extracts text/raw column values from a DataRow ('D') payload.
// NULL columns are represented as empty string with isNull[i] == true.
func DecodeDataRowValues(payload []byte) (vals []string, isNull []bool, err error) {
	if len(payload) < 2 {
		return nil, nil, ErrMalformedRow
	}
	numCols := int(binary.BigEndian.Uint16(payload[:2]))
	rest := payload[2:]
	vals = make([]string, numCols)
	isNull = make([]bool, numCols)

	for i := 0; i < numCols; i++ {
		if len(rest) < 4 {
			return nil, nil, ErrMalformedRow
		}
		colLen := int32(binary.BigEndian.Uint32(rest[:4]))
		rest = rest[4:]
		if colLen == -1 {
			isNull[i] = true
			continue
		}
		if colLen < 0 || len(rest) < int(colLen) {
			return nil, nil, ErrMalformedRow
		}
		vals[i] = string(rest[:colLen])
		rest = rest[colLen:]
	}
	return vals, isNull, nil
}

