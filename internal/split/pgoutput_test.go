package split

import (
	"encoding/binary"
	"testing"
)

func TestPGOutputDecoder(t *testing.T) {
	dec := NewPGOutputDecoder()

	// 1. Relation ('R'): relID=101, schema="public", name="orders", replica='d', 2 cols: id, user_id
	var rel []byte
	rel = append(rel, 'R')
	rel = binary.BigEndian.AppendUint32(rel, 101)
	rel = append(rel, "public\x00orders\x00"...)
	rel = append(rel, 'd')
	rel = binary.BigEndian.AppendUint16(rel, 2)
	rel = append(rel, 1)
	rel = append(rel, "id\x00"...)
	rel = binary.BigEndian.AppendUint32(rel, 23)
	rel = binary.BigEndian.AppendUint32(rel, 0xffffffff)
	rel = append(rel, 0)
	rel = append(rel, "user_id\x00"...)
	rel = binary.BigEndian.AppendUint32(rel, 23)
	rel = binary.BigEndian.AppendUint32(rel, 0xffffffff)

	if _, isDML, err := dec.Decode(rel); err != nil || isDML {
		t.Fatalf("Relation decode failed: isDML=%v err=%v", isDML, err)
	}
	if dec.Relations[101].Name != "orders" || len(dec.Relations[101].Columns) != 2 {
		t.Fatalf("unexpected relation: %+v", dec.Relations[101])
	}

	// 2. Insert ('I'): relID=101, 'N', 2 cols: ("1", "42")
	var ins []byte
	ins = append(ins, 'I')
	ins = binary.BigEndian.AppendUint32(ins, 101)
	ins = append(ins, 'N')
	ins = binary.BigEndian.AppendUint16(ins, 2)
	ins = append(ins, 't')
	ins = binary.BigEndian.AppendUint32(ins, 1)
	ins = append(ins, "1"...)
	ins = append(ins, 't')
	ins = binary.BigEndian.AppendUint32(ins, 2)
	ins = append(ins, "42"...)

	ev, isDML, err := dec.Decode(ins)
	if err != nil || !isDML {
		t.Fatalf("Insert decode failed: isDML=%v err=%v", isDML, err)
	}
	if ev.Op != 'I' || ev.NewTuple[0].Value != "1" || ev.NewTuple[1].Value != "42" {
		t.Fatalf("unexpected Insert event: %+v", ev)
	}

	// 3. Delete ('D'): relID=101, 'K', 2 cols: ("1", NULL)
	var del []byte
	del = append(del, 'D')
	del = binary.BigEndian.AppendUint32(del, 101)
	del = append(del, 'K')
	del = binary.BigEndian.AppendUint16(del, 2)
	del = append(del, 't')
	del = binary.BigEndian.AppendUint32(del, 1)
	del = append(del, "1"...)
	del = append(del, 'n')

	evDel, isDML, err := dec.Decode(del)
	if err != nil || !isDML || evDel.Op != 'D' || evDel.OldTuple[1].Kind != 'n' {
		t.Fatalf("unexpected Delete event: %+v isDML=%v err=%v", evDel, isDML, err)
	}
}

