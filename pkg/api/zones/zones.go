package zones

import (
	"cdn/pkg/database"
	"cdn/pkg/verifier"
	"errors"
	"regexp"
	"strings"

	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
	"golang.org/x/net/publicsuffix"
)

var labelPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func normaliseZoneName(name string) (string, error) {
	name = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(name)), ".")
	if len(verifier.RecordName(name)) > 253 {
		return "", errors.New("name is too long")
	}
	labels := strings.Split(name, ".")
	if len(labels) < 2 {
		return "", errors.New("name must be a domain such as example.com")
	}
	for _, label := range labels {
		if !labelPattern.MatchString(label) {
			return "", errors.New("name must be a valid domain, internationalised names must use punycode")
		}
	}
	suffix, icann := publicsuffix.PublicSuffix(name)
	if !icann && !strings.Contains(suffix, ".") {
		return "", errors.New("name must use a known top-level domain")
	}
	main, err := publicsuffix.EffectiveTLDPlusOne(name)
	if err != nil {
		return "", errors.New("name must be a domain such as example.com")
	}
	if main != name {
		return "", errors.New("name must be the main domain (" + main + "), subdomains are added as domains under it")
	}
	return name, nil
}

func zoneResponse(z database.Zone) cdnStructs.ZoneResponse {
	return cdnStructs.ZoneResponse{
		Id:     z.Id,
		Name:   z.Name,
		Status: z.Status,
		Record: cdnStructs.ZoneRecord{
			Name:  verifier.RecordName(z.Name),
			Type:  "TXT",
			Value: z.Token,
		},
		LastError:     z.LastError,
		VerifiedAt:    z.VerifiedAt,
		LastCheckedAt: z.LastCheckedAt,
		FailingSince:  z.FailingSince,
		CreatedAt:     z.CreatedAt,
	}
}
