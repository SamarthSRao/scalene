package split

import (
	"bytes"
	"encoding/binary"
	"errors"
)

var ErrMalformedPGOutput = errors.New("split: malformed pgoutput message")

type RelationCol struct {
	Flags   byte
	Name    string
	TypeOID uint32
	TypeMod int32
}

type Relation struct {
	ID      uint32
	Schema  string
	Name    string
	Columns []RelationCol
}

type TupleCol struct {
	Kind  byte // 'n' = NULL, 'u' = unchanged TOAST, 't' = text
	Value string
}

type CDCEvent struct {
	Op         byte // 'I', 'U', 'D'
	RelationID uint32
	NewTuple   []TupleCol
	OldTuple   []TupleCol
}

// PGOutputDecoder decodes Postgres logical replication (pgoutput v1) binary messages.
type PGOutputDecoder struct {
	Relations map[uint32]Relation
}

func NewPGOutputDecoder() *PGOutputDecoder {
	return &PGOutputDecoder{Relations: make(map[uint32]Relation)}
}

// Decode parses one pgoutput message payload. Returns (event, true, nil) for I/U/D,
// or (zero, false, nil) for metadata/tx messages (R/B/C).
func (d *PGOutputDecoder) Decode(data []byte) (CDCEvent, bool, error) {
	if len(data) == 0 {
		return CDCEvent{}, false, ErrMalformedPGOutput
	}
	msgType := data[0]
	rest := data[1:]

	switch msgType {
	case 'R': // Relation
		if len(rest) < 4 {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		relID := binary.BigEndian.Uint32(rest[:4])
		rest = rest[4:]
		schema, after, ok := readCStr(rest)
		if !ok {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		name, after, ok := readCStr(after)
		if !ok || len(after) < 3 {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		after = after[1:] // skip replica identity byte
		numCols := int(binary.BigEndian.Uint16(after[:2]))
		after = after[2:]

		cols := make([]RelationCol, numCols)
		for i := 0; i < numCols; i++ {
			if len(after) < 1 {
				return CDCEvent{}, false, ErrMalformedPGOutput
			}
			flags := after[0]
			colName, next, ok := readCStr(after[1:])
			if !ok || len(next) < 8 {
				return CDCEvent{}, false, ErrMalformedPGOutput
			}
			oid := binary.BigEndian.Uint32(next[:4])
			mod := int32(binary.BigEndian.Uint32(next[4:8]))
			cols[i] = RelationCol{Flags: flags, Name: colName, TypeOID: oid, TypeMod: mod}
			after = next[8:]
		}
		d.Relations[relID] = Relation{ID: relID, Schema: schema, Name: name, Columns: cols}
		return CDCEvent{}, false, nil

	case 'I': // Insert
		if len(rest) < 5 || rest[4] != 'N' {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		relID := binary.BigEndian.Uint32(rest[:4])
		tuple, _, err := decodeTupleData(rest[5:])
		if err != nil {
			return CDCEvent{}, false, err
		}
		return CDCEvent{Op: 'I', RelationID: relID, NewTuple: tuple}, true, nil

	case 'U': // Update
		if len(rest) < 5 {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		relID := binary.BigEndian.Uint32(rest[:4])
		after := rest[4:]
		var oldTuple []TupleCol
		if after[0] == 'K' || after[0] == 'O' {
			var err error
			oldTuple, after, err = decodeTupleData(after[1:])
			if err != nil {
				return CDCEvent{}, false, err
			}
		}
		if len(after) < 1 || after[0] != 'N' {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		newTuple, _, err := decodeTupleData(after[1:])
		if err != nil {
			return CDCEvent{}, false, err
		}
		return CDCEvent{Op: 'U', RelationID: relID, NewTuple: newTuple, OldTuple: oldTuple}, true, nil

	case 'D': // Delete
		if len(rest) < 5 || (rest[4] != 'K' && rest[4] != 'O') {
			return CDCEvent{}, false, ErrMalformedPGOutput
		}
		relID := binary.BigEndian.Uint32(rest[:4])
		oldTuple, _, err := decodeTupleData(rest[5:])
		if err != nil {
			return CDCEvent{}, false, err
		}
		return CDCEvent{Op: 'D', RelationID: relID, OldTuple: oldTuple}, true, nil

	default:
		// 'B' (Begin), 'C' (Commit), 'O' (Origin), 'T' (Truncate), etc.
		return CDCEvent{}, false, nil
	}
}

func decodeTupleData(b []byte) ([]TupleCol, []byte, error) {
	if len(b) < 2 {
		return nil, nil, ErrMalformedPGOutput
	}
	numCols := int(binary.BigEndian.Uint16(b[:2]))
	rest := b[2:]
	cols := make([]TupleCol, numCols)

	for i := 0; i < numCols; i++ {
		if len(rest) < 1 {
			return nil, nil, ErrMalformedPGOutput
		}
		kind := rest[0]
		rest = rest[1:]
		switch kind {
		case 'n', 'u':
			cols[i] = TupleCol{Kind: kind}
		case 't':
			if len(rest) < 4 {
				return nil, nil, ErrMalformedPGOutput
			}
			l := int(binary.BigEndian.Uint32(rest[:4]))
			rest = rest[4:]
			if l < 0 || len(rest) < l {
				return nil, nil, ErrMalformedPGOutput
			}
			cols[i] = TupleCol{Kind: 't', Value: string(rest[:l])}
			rest = rest[l:]
		default:
			return nil, nil, ErrMalformedPGOutput
		}
	}
	return cols, rest, nil
}

func readCStr(b []byte) (string, []byte, bool) {
	idx := bytes.IndexByte(b, 0)
	if idx < 0 {
		return "", nil, false
	}
	return string(b[:idx]), b[idx+1:], true
}

