package database

import (
	"time"

	"github.com/upper/db/v4"
)

func (d *Database) AuditOutbox() db.Store {
	return d.session.Collection("audit_outbox")
}

func (d *Database) InsertAuditEvent(payload []byte) error {
	_, err := d.AuditOutbox().Insert(&AuditOutbox{
		Payload:   payload,
		CreatedAt: time.Now(),
	})
	return err
}

func (d *Database) ShipAuditEvents(limit int, send func(payloads [][]byte) error) (int, error) {
	var count int
	err := d.session.Tx(func(sess db.Session) error {
		rows, err := sess.SQL().Query(`
			SELECT id, payload, created_at FROM audit_outbox
			ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		var claimed []AuditOutbox
		if err := sess.SQL().NewIterator(rows).All(&claimed); err != nil {
			return err
		}
		if len(claimed) == 0 {
			return nil
		}

		ids := make([]int64, len(claimed))
		payloads := make([][]byte, len(claimed))
		for i, row := range claimed {
			ids[i] = row.Id
			payloads[i] = row.Payload
		}
		if err := send(payloads); err != nil {
			return err
		}
		count = len(claimed)
		return sess.Collection("audit_outbox").Find(db.Cond{"id IN": ids}).Delete()
	})
	return count, err
}
