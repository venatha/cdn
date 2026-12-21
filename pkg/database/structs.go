package database

import (
	"time"

	"github.com/upper/db/v4/adapter/postgresql"
)

type Region struct {
	Id             string                 `db:"id"`
	Code           string                 `db:"code"`
	Name           string                 `db:"name"`
	City           string                 `db:"city"`
	CountryCode    string                 `db:"country"`
	UnicastV4      string                 `db:"unicast_v4"`
	UnicastV6      string                 `db:"unicast_v6"`
	Latitude       *float64               `db:"latitude"`
	Longitude      *float64               `db:"longitude"`
	IsEnabled      bool                   `db:"is_enabled"`
	IsCanary       bool                   `db:"is_canary"`
	BgpCommunities postgresql.StringArray `db:"bgp_communities"`
	TokenHash      string                 `db:"token_hash,omitempty"`
	CreatedAt      time.Time              `db:"created_at,omitempty"`
}

type AnycastPrefix struct {
	Id        string    `db:"id"`
	Prefix    string    `db:"prefix"`
	CreatedAt time.Time `db:"created_at,omitempty"`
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

type Domain struct {
	Id                        string                 `db:"id"`
	AccountName               string                 `db:"account_name"`
	ZoneId                    string                 `db:"zone_id"`
	Hostname                  string                 `db:"hostname"`
	OriginUrl                 string                 `db:"origin_url"`
	OriginHostHeader          string                 `db:"origin_host_header"`
	OriginSkipVerify          bool                   `db:"origin_skip_verify"`
	CacheEnabled              bool                   `db:"cache_enabled"`
	CacheExtensions           postgresql.StringArray `db:"cache_extensions"`
	CacheDefaultTtl           int                    `db:"cache_default_ttl"`
	CacheMaxBytes             int64                  `db:"cache_max_bytes"`
	CacheStaleIfError         *int                   `db:"cache_stale_if_error"`
	CacheStaleWhileRevalidate *int                   `db:"cache_stale_while_revalidate"`
	Generation                int64                  `db:"generation,omitempty"`
	CreatedAt                 time.Time              `db:"created_at,omitempty"`
	UpdatedAt                 time.Time              `db:"updated_at,omitempty"`
}

type DomainWithZone struct {
	Domain     `db:",inline"`
	ZoneStatus string `db:"zone_status"`
}

type DomainRegion struct {
	DomainId string `db:"domain_id"`
	Region   `db:",inline"`
}

type Certificate struct {
	DomainId     string                 `db:"domain_id"`
	CertPem      string                 `db:"cert_pem"`
	KeyEncrypted string                 `db:"key_encrypted"`
	Issuer       string                 `db:"issuer"`
	Sans         postgresql.StringArray `db:"sans"`
	NotAfter     time.Time              `db:"not_after"`
	CreatedAt    time.Time              `db:"created_at,omitempty"`
}

type Purge struct {
	Id            string                 `db:"id"`
	Seq           uint64                 `db:"seq,omitempty"`
	DomainId      string                 `db:"domain_id"`
	AccountName   string                 `db:"account_name"`
	Urls          postgresql.StringArray `db:"urls"`
	IsSoft        bool                   `db:"is_soft"`
	IsAll         bool                   `db:"is_all"`
	ConfigVersion *uint64                `db:"config_version,omitempty"`
	Status        string                 `db:"status"`
	CreatedBy     string                 `db:"created_by"`
	CreatedAt     time.Time              `db:"created_at,omitempty"`
	DoneAt        *time.Time             `db:"done_at,omitempty"`
}

type PurgeWithHostname struct {
	Purge    `db:",inline"`
	Hostname string `db:"hostname"`
}

type Node struct {
	RegionId       string    `db:"region_id"`
	Name           string    `db:"name"`
	AppliedVersion uint64    `db:"applied_version"`
	AppliedPurge   uint64    `db:"applied_purge"`
	IsReady        bool      `db:"is_ready"`
	Error          string    `db:"error"`
	FirstSeenAt    time.Time `db:"first_seen_at,omitempty"`
	LastSeenAt     time.Time `db:"last_seen_at,omitempty"`
}

type AuditOutbox struct {
	Id        int64     `db:"id,omitempty"`
	Payload   []byte    `db:"payload"`
	CreatedAt time.Time `db:"created_at"`
}
