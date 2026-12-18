package database

import "time"

type Region struct {
	Id          string    `db:"id"`
	Code        string    `db:"code"`
	Name        string    `db:"name"`
	City        string    `db:"city"`
	CountryCode string    `db:"country"`
	UnicastV4   string    `db:"unicast_v4"`
	UnicastV6   string    `db:"unicast_v6"`
	IsEnabled   bool      `db:"is_enabled"`
	CreatedAt   time.Time `db:"created_at,omitempty"`
}

type Zone struct {
	Id            string     `db:"id"`
	AccountName   string     `db:"account_name"`
	Name          string     `db:"name"`
	Token         string     `db:"token"`
	Status        string     `db:"status"`
	VerifiedAt    *time.Time `db:"verified_at"`
	LastCheckedAt *time.Time `db:"last_checked_at"`
	FailingSince  *time.Time `db:"failing_since"`
	LastError     string     `db:"last_error"`
	CreatedAt     time.Time  `db:"created_at,omitempty"`
}

type AuditOutbox struct {
	Id        int64     `db:"id,omitempty"`
	Payload   []byte    `db:"payload"`
	CreatedAt time.Time `db:"created_at"`
}
