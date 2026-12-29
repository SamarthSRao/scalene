package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
)

var ErrMalformedExtMsg = errors.New("wire: malformed extended query message")

type ParseMsg struct {
	StmtName string
	Query    string
}

type BindMsg struct {
	PortalName string
	StmtName   string
	Params     []string // decoded string representation for shard-key hashing (empty if NULL)
	ParamNull  []bool
}

// DecodeParse decodes a Frontend Parse ('P') payload:
// [stmtName\0][query\0][int16 numParamOIDs][int32[] oids]
func DecodeParse(payload []byte) (ParseMsg, error) {
	stmt, rest, ok := readCString(payload)
	if !ok {
		return ParseMsg{}, ErrMalformedExtMsg
	}
	query, _, ok := readCString(rest)
	if !ok {
		return ParseMsg{}, ErrMalformedExtMsg
	}
	return ParseMsg{StmtName: stmt, Query: query}, nil
}

// DecodeBind decodes a Frontend Bind ('B') payload to extract portal, stmt, and parameters.
func DecodeBind(payload []byte) (BindMsg, error) {
	portal, rest, ok := readCString(payload)
	if !ok {
		return BindMsg{}, ErrMalformedExtMsg
	}
	stmt, rest, ok := readCString(rest)
	if !ok {
		return BindMsg{}, ErrMalformedExtMsg
	}

	if len(rest) < 2 {
		return BindMsg{}, ErrMalformedExtMsg
	}
	numFormats := int(binary.BigEndian.Uint16(rest[:2]))
	rest = rest[2:]
	if len(rest) < numFormats*2 {
		return BindMsg{}, ErrMalformedExtMsg
	}
	formats := make([]uint16, numFormats)
	for i := 0; i < numFormats; i++ {
		formats[i] = binary.BigEndian.Uint16(rest[i*2 : i*2+2])
	}
	rest = rest[numFormats*2:]

	if len(rest) < 2 {
		return BindMsg{}, ErrMalformedExtMsg
	}
	numParams := int(binary.BigEndian.Uint16(rest[:2]))
	rest = rest[2:]

	params := make([]string, numParams)
	paramNull := make([]bool, numParams)
	for i := 0; i < numParams; i++ {
		if len(rest) < 4 {
			return BindMsg{}, ErrMalformedExtMsg
		}
		pLen := int32(binary.BigEndian.Uint32(rest[:4]))
		rest = rest[4:]
		if pLen == -1 {
			paramNull[i] = true
			continue
		}
		if pLen < 0 || len(rest) < int(pLen) {
			return BindMsg{}, ErrMalformedExtMsg
		}
		raw := rest[:pLen]
		rest = rest[pLen:]

		fmtCode := uint16(0)
		if len(formats) == 1 {
			fmtCode = formats[0]
		} else if i < len(formats) {
			fmtCode = formats[i]
		}

		if fmtCode == 1 {
			// Binary format: support 4-byte int32, 8-byte int64, or fallback raw string.
			switch len(raw) {
			case 4:
				params[i] = strconv.FormatInt(int64(int32(binary.BigEndian.Uint32(raw))), 10)
			case 8:
				params[i] = strconv.FormatInt(int64(binary.BigEndian.Uint64(raw)), 10)
			default:
				params[i] = string(raw)
			}
		} else {
			params[i] = string(raw)
		}
	}

	return BindMsg{
		PortalName: portal,
		StmtName:   stmt,
		Params:     params,
		ParamNull:  paramNull,
	}, nil
}

// DecodeCloseName extracts the target statement/portal name from Close ('C') or Describe ('D').
func DecodeCloseName(payload []byte) (kind byte, name string, ok bool) {
	if len(payload) < 2 {
		return 0, "", false
	}
	n, _, ok := readCString(payload[1:])
	return payload[0], n, ok
}

func readCString(b []byte) (s string, rest []byte, ok bool) {
	idx := bytes.IndexByte(b, 0)
	if idx < 0 {
		return "", nil, false
	}
	return string(b[:idx]), b[idx+1:], true
}

