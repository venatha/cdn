package regions

import (
	"cdn/pkg/database"
	"errors"
	"net/netip"
	"regexp"

	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

var (
	codePattern    = regexp.MustCompile(`^[a-z0-9-]{2,50}$`)
	countryPattern = regexp.MustCompile(`^[A-Z]{2}$`)
)

func validateRegion(r cdnStructs.RegionRequest) error {
	if !codePattern.MatchString(r.Code) {
		return errors.New("code must be 2-50 lowercase letters, numbers or dashes")
	}
	if r.Name == "" || len(r.Name) > 250 {
		return errors.New("name is required")
	}
	if r.City == "" || len(r.City) > 250 {
		return errors.New("city is required")
	}
	if !countryPattern.MatchString(r.CountryCode) {
		return errors.New("country_code must be an ISO 3166 alpha-2 code")
	}
	if r.UnicastV4 != "" {
		ip, err := netip.ParseAddr(r.UnicastV4)
		if err != nil || !ip.Is4() {
			return errors.New("unicast_v4 must be an IPv4 address")
		}
	}
	if r.UnicastV6 != "" {
		ip, err := netip.ParseAddr(r.UnicastV6)
		if err != nil || !ip.Is6() || ip.Is4In6() {
			return errors.New("unicast_v6 must be an IPv6 address")
		}
	}
	return nil
}

func regionFor(id string, r cdnStructs.RegionRequest) database.Region {
	return database.Region{
		Id:          id,
		Code:        r.Code,
		Name:        r.Name,
		City:        r.City,
		CountryCode: r.CountryCode,
		UnicastV4:   r.UnicastV4,
		UnicastV6:   r.UnicastV6,
		IsEnabled:   r.IsEnabled,
		IsCanary:    r.IsCanary,
	}
}

func regionResponse(r database.Region) cdnStructs.RegionResponse {
	return cdnStructs.RegionResponse{
		Id:          r.Id,
		Code:        r.Code,
		Name:        r.Name,
		City:        r.City,
		CountryCode: r.CountryCode,
		UnicastV4:   r.UnicastV4,
		UnicastV6:   r.UnicastV6,
		IsEnabled:   r.IsEnabled,
		IsCanary:    r.IsCanary,
		HasToken:    r.TokenHash != "",
	}
}
