package database

import (
	"time"

	"github.com/upper/db/v4"
)

type RolloutState struct {
	Id              int       `db:"id"`
	PromotedVersion uint64    `db:"promoted_version"`
	IsHalted        bool      `db:"is_halted"`
	IsRolledBack    bool      `db:"is_rolled_back"`
	Reason          string    `db:"reason"`
	UpdatedAt       time.Time `db:"updated_at"`
}

func (d *Database) GetRolloutState() (*RolloutState, error) {
	var state RolloutState
	err := d.session.Collection("rollout_state").Find(db.Cond{"id": 1}).One(&state)
	return &state, err
}

// PromoteVersion moves the promoted version forward (never back) and stamps the versions it now includes.
func (d *Database) PromoteVersion(version uint64) error {
	return d.session.Tx(func(sess db.Session) error {
		_, err := sess.SQL().Exec(`
			UPDATE rollout_state SET promoted_version = GREATEST(promoted_version, ?), updated_at = ? WHERE id = 1`,
			version, time.Now())
		if err != nil {
			return err
		}
		_, err = sess.SQL().Exec(`
			UPDATE config_versions SET promoted_at = ? WHERE version <= ? AND promoted_at IS NULL`,
			time.Now(), version)
		return err
	})
}

// PromoteLatest promotes the newest stored version, for staff skipping the canary bake.
func (d *Database) PromoteLatest() error {
	_, err := d.session.SQL().Exec(`
		UPDATE rollout_state SET
			promoted_version = GREATEST(promoted_version, (SELECT COALESCE(MAX(version), 0) FROM config_versions)),
			updated_at = ?
		WHERE id = 1`, time.Now())
	return err
}

func (d *Database) SetRolloutFlags(halted bool, rolledBack bool) error {
	_, err := d.session.SQL().
		Update("rollout_state").
		Set("is_halted", halted, "is_rolled_back", rolledBack, "updated_at", time.Now()).
		Where("id = 1").
		Exec()
	return err
}

func (d *Database) SetRolloutReason(reason string) error {
	_, err := d.session.SQL().Update("rollout_state").Set("reason", reason).Where("id = 1").Exec()
	return err
}

func (d *Database) LatestConfigVersion() (uint64, error) {
	var version uint64
	row, err := d.session.SQL().QueryRow(`SELECT COALESCE(MAX(version), 0) FROM config_versions`)
	if err != nil {
		return 0, err
	}
	err = row.Scan(&version)
	return version, err
}

// GetCanaryNodes returns nodes in canary regions seen since the given time.
func (d *Database) GetCanaryNodes(since time.Time) ([]Node, error) {
	var nodes []Node
	err := d.session.SQL().
		Select("n.*").
		From("nodes AS n").
		Join("regions AS r").On("r.id = n.region_id").
		Where("r.is_canary AND n.last_seen_at > ?", since).
		OrderBy("n.region_id", "n.name").
		All(&nodes)
	return nodes, err
}
