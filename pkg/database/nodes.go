package database

import (
	"time"

	"github.com/upper/db/v4"
)

func (d *Database) Nodes() db.Store {
	return d.session.Collection("nodes")
}

func (d *Database) SaveNode(node Node) error {
	_, err := d.session.SQL().Exec(`
		INSERT INTO nodes (region_id, name, applied_version, applied_purge, is_ready, error, first_seen_at, last_seen_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (region_id, name) DO UPDATE SET
			applied_version = EXCLUDED.applied_version,
			applied_purge = EXCLUDED.applied_purge,
			is_ready = EXCLUDED.is_ready,
			error = EXCLUDED.error,
			last_seen_at = EXCLUDED.last_seen_at`,
		node.RegionId, node.Name, node.AppliedVersion, node.AppliedPurge, node.IsReady, node.Error, time.Now(), time.Now())
	return err
}

func (d *Database) GetNodes(regionId string, limit int, page int) ([]Node, int, error) {
	cond := db.Cond{}
	if regionId != "" {
		cond = db.Cond{"region_id": regionId}
	}
	res := d.Nodes().Find(cond).OrderBy("region_id", "name")
	count, err := res.Count()
	if err != nil {
		return nil, 0, err
	}
	var nodes []Node
	err = res.Paginate(uint(limit)).Page(uint(page)).All(&nodes)
	return nodes, int(count), err
}
