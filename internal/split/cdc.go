package split

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/scalene/dbproxy/internal/planner"
)

// ApplyCDCEvent filters a decoded pgoutput event by logical shard range [start..end]
// and applies the row change to dst.
func ApplyCDCEvent(ctx context.Context, dst *pgx.Conn, dec *PGOutputDecoder, colo planner.ColoConfig, numLogical, start, end int, ev CDCEvent) (bool, error) {
	rel, ok := dec.Relations[ev.RelationID]
	if !ok {
		return false, nil
	}

	// Verify relation belongs to target Colo.
	inColo := false
	for _, t := range colo.Tables {
		if strings.EqualFold(t, rel.Name) {
			inColo = true
			break
		}
	}
	if !inColo {
		return false, nil
	}

	keyIdx := -1
	for i, c := range rel.Columns {
		if strings.EqualFold(c.Name, colo.ShardKey) {
			keyIdx = i
			break
		}
	}
	if keyIdx < 0 {
		return false, nil
	}

	tuple := ev.NewTuple
	if ev.Op == 'D' {
		tuple = ev.OldTuple
	}
	if keyIdx >= len(tuple) || tuple[keyIdx].Kind != 't' {
		return false, nil
	}
	bucket := hashBucket(colo.Name, tuple[keyIdx].Value, numLogical)
	if bucket < start || bucket > end {
		return false, nil
	}

	switch ev.Op {
	case 'I', 'U':
		cols := make([]string, len(rel.Columns))
		placeholders := make([]string, len(rel.Columns))
		args := make([]any, len(rel.Columns))
		for i, c := range rel.Columns {
			cols[i] = pgx.Identifier{c.Name}.Sanitize()
			placeholders[i] = fmt.Sprintf("$%d", i+1)
			if i < len(tuple) && tuple[i].Kind == 't' {
				args[i] = tuple[i].Value
			} else {
				args[i] = nil
			}
		}
		sql := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON CONFLICT DO NOTHING",
			pgx.Identifier{rel.Name}.Sanitize(),
			strings.Join(cols, ", "),
			strings.Join(placeholders, ", "),
		)
		_, err := dst.Exec(ctx, sql, args...)
		return err == nil, err

	case 'D':
		// Delete using first non-null key column(s) available in OldTuple.
		var conds []string
		var args []any
		for i, c := range rel.Columns {
			if i < len(tuple) && tuple[i].Kind == 't' {
				args = append(args, tuple[i].Value)
				conds = append(conds, fmt.Sprintf("%s = $%d", pgx.Identifier{c.Name}.Sanitize(), len(args)))
			}
		}
		if len(conds) == 0 {
			return false, nil
		}
		sql := fmt.Sprintf("DELETE FROM %s WHERE %s",
			pgx.Identifier{rel.Name}.Sanitize(),
			strings.Join(conds, " AND "),
		)
		_, err := dst.Exec(ctx, sql, args...)
		return err == nil, err
	}
	return false, nil
}

// StreamReplication connects to srcDSN with replication=database, streams pgoutput
// from slotName/pubName, and applies matching [start..end] changes to dstDSN until ctx cancels.
func StreamReplication(ctx context.Context, srcDSN, dstDSN, slotName, pubName string, colo planner.ColoConfig, numLogical, start, end int) error {
	sep := "?"
	if strings.Contains(srcDSN, "?") {
		sep = "&"
	}
	replConn, err := pgconn.Connect(ctx, srcDSN+sep+"replication=database")
	if err != nil {
		return err
	}
	defer replConn.Close(ctx)

	dst, err := pgx.Connect(ctx, dstDSN)
	if err != nil {
		return err
	}
	defer dst.Close(ctx)

	startSQL := fmt.Sprintf("START_REPLICATION SLOT %s LOGICAL 0/0 (proto_version '1', publication_names '%s')", slotName, pubName)
	replConn.Frontend().Send(&pgproto3.Query{String: startSQL})
	if err := replConn.Frontend().Flush(); err != nil {
		return err
	}

	dec := NewPGOutputDecoder()
	var lastLSN uint64

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		msg, err := replConn.ReceiveMessage(ctx)
		if err != nil {
			return err
		}
		cd, ok := msg.(*pgproto3.CopyData)
		if !ok || len(cd.Data) == 0 {
			continue
		}
		switch cd.Data[0] {
		case 'w': // XLogData: [1B 'w'][8B walStart][8B walEnd][8B sendTime][pgoutput...]
			if len(cd.Data) < 25 {
				continue
			}
			lastLSN = binary.BigEndian.Uint64(cd.Data[9:17])
			ev, isDML, err := dec.Decode(cd.Data[25:])
			if err != nil {
				return err
			}
			if isDML {
				if _, err := ApplyCDCEvent(ctx, dst, dec, colo, numLogical, start, end, ev); err != nil {
					return err
				}
			}
		case 'k': // PrimaryKeepalive: [1B 'k'][8B walEnd][8B sendTime][1B replyRequested]
			if len(cd.Data) >= 18 && cd.Data[17] == 1 {
				if err := sendStandbyStatus(replConn, lastLSN); err != nil {
					return err
				}
			}
		}
	}
}

func sendStandbyStatus(conn *pgconn.PgConn, lsn uint64) error {
	var buf [34]byte
	buf[0] = 'r'
	binary.BigEndian.PutUint64(buf[1:9], lsn)
	binary.BigEndian.PutUint64(buf[9:17], lsn)
	binary.BigEndian.PutUint64(buf[17:25], lsn)
	pgEpoch := uint64(time.Since(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).Microseconds())
	binary.BigEndian.PutUint64(buf[25:33], pgEpoch)
	buf[33] = 0
	conn.Frontend().Send(&pgproto3.CopyData{Data: buf[:]})
	return conn.Frontend().Flush()
}
