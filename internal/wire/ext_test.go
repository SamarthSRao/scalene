package wire

import (
	"encoding/binary"
	"testing"
)

func TestDecodeParseAndBind(t *testing.T) {
	// Parse: stmt="s1", query="SELECT * FROM orders WHERE user_id = $1", 0 param OIDs
	var pBuf []byte
	pBuf = append(pBuf, "s1\x00"...)
	pBuf = append(pBuf, "SELECT * FROM orders WHERE user_id = $1\x00"...)
	pBuf = append(pBuf, 0, 0) // 0 OIDs

	pm, err := DecodeParse(pBuf)
	if err != nil {
		t.Fatalf("DecodeParse: %v", err)
	}
	if pm.StmtName != "s1" || pm.Query != "SELECT * FROM orders WHERE user_id = $1" {
		t.Fatalf("unexpected ParseMsg: %+v", pm)
	}

	// Bind: portal="", stmt="s1", 1 binary format (1), 1 param (int32 = 42), 0 res formats
	var bBuf []byte
	bBuf = append(bBuf, 0)         // portal ""
	bBuf = append(bBuf, "s1\x00"...)
	bBuf = binary.BigEndian.AppendUint16(bBuf, 1) // 1 format code
	bBuf = binary.BigEndian.AppendUint16(bBuf, 1) // binary
	bBuf = binary.BigEndian.AppendUint16(bBuf, 1) // 1 param
	bBuf = binary.BigEndian.AppendUint32(bBuf, 4) // len 4
	bBuf = binary.BigEndian.AppendUint32(bBuf, 42)
	bBuf = binary.BigEndian.AppendUint16(bBuf, 0) // 0 res formats

	bm, err := DecodeBind(bBuf)
	if err != nil {
		t.Fatalf("DecodeBind: %v", err)
	}
	if bm.StmtName != "s1" || len(bm.Params) != 1 || bm.Params[0] != "42" {
		t.Fatalf("unexpected BindMsg: %+v", bm)
	}
}

