package verifier

import (
	"cdn/pkg/database"
	"context"
	"errors"
	"net"
	"slices"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	RecordPrefix = "_m247-cdn"

	checkInterval   = time.Minute
	pendingInterval = 5 * time.Minute
	pendingFor      = 7 * 24 * time.Hour
	recheckInterval = 24 * time.Hour
	suspendAfter    = 7 * 24 * time.Hour
	lookupTimeout   = 10 * time.Second
)

type Verifier struct {
	db *database.Database
}

func New(db *database.Database) *Verifier {
	return &Verifier{db: db}
}

func RecordName(zone string) string {
	return RecordPrefix + "." + zone
}

func (v *Verifier) Run() {
	for range time.Tick(checkInterval) {
		zones, err := v.db.DueZones(pendingInterval, pendingFor, recheckInterval, 100)
		if err != nil {
			log.WithError(err).Error("Failed to get zones to verify")
			continue
		}
		for i := range zones {
			if err := v.Verify(&zones[i]); err != nil {
				log.WithFields(log.Fields{
					"zone_id": zones[i].Id,
					"zone":    zones[i].Name,
				}).WithError(err).Error("Failed to verify zone")
			}
		}
	}
}

func (v *Verifier) Verify(zone *database.Zone) error {
	found, err := v.lookup(zone)
	now := time.Now()
	zone.LastCheckedAt = &now
	fields := log.Fields{"zone_id": zone.Id, "zone": zone.Name, "account_name": zone.AccountName}

	if err != nil {
		log.WithFields(fields).WithError(err).Warn("Zone verification lookup failed")
		zone.LastError = "DNS lookup failed, will retry"
		return v.db.UpdateZone(zone)
	}

	if !found {
		zone.LastError = "TXT record not found"
		switch zone.Status {
		case database.ZoneVerified:
			zone.Status = database.ZoneFailing
			zone.FailingSince = &now
			log.WithFields(fields).Warn("Zone verification failing")
		case database.ZoneFailing:
			if zone.FailingSince == nil {
				zone.FailingSince = &now
			}
			if now.Sub(*zone.FailingSince) >= suspendAfter {
				zone.Status = database.ZoneSuspended
				log.WithFields(fields).Warn("Zone suspended")
			}
		}
		return v.db.UpdateZone(zone)
	}

	zone.LastError = ""
	zone.FailingSince = nil
	if zone.Status == database.ZoneVerified || zone.Status == database.ZoneFailing {
		zone.Status = database.ZoneVerified
		return v.db.UpdateZone(zone)
	}

	previous := zone.Status
	zone.Status = database.ZoneVerified
	zone.VerifiedAt = &now
	removed, err := v.db.ClaimZone(zone)
	if errors.Is(err, database.ErrZoneConflict) {
		zone.Status = previous
		zone.VerifiedAt = nil
		zone.LastError = "Zone is verified by another account"
		return v.db.UpdateZone(zone)
	}
	if err != nil {
		zone.Status = previous
		zone.VerifiedAt = nil
		return err
	}

	for _, r := range removed {
		log.WithFields(log.Fields{
			"zone_id":            r.Id,
			"zone":               r.Name,
			"account_name":       r.AccountName,
			"claimed_by_zone_id": zone.Id,
			"claimed_by_account": zone.AccountName,
		}).Warn("Suspended zone removed by new owner")
	}
	log.WithFields(fields).Info("Zone verified")
	return nil
}

func (v *Verifier) lookup(zone *database.Zone) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), lookupTimeout)
	defer cancel()

	records, err := net.DefaultResolver.LookupTXT(ctx, RecordName(zone.Name))
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return slices.Contains(records, zone.Token), nil
}
