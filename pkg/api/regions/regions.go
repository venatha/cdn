package regions

import (
	"cdn/pkg/database"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"strconv"
	"strings"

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
	if (r.Latitude == nil) != (r.Longitude == nil) {
		return errors.New("latitude and longitude must be set together")
	}
	if r.Latitude != nil && (*r.Latitude < -90 || *r.Latitude > 90 || *r.Longitude < -180 || *r.Longitude > 180) {
		return errors.New("latitude must be between -90 and 90 and longitude between -180 and 180")
	}
	if len(r.BgpCommunities) > 20 {
		return errors.New("bgp_communities has more than 20 entries")
	}
	for _, community := range r.BgpCommunities {
		if !validCommunity(community) {
			return fmt.Errorf("bgp_communities: %q must be a standard (65000:100) or large (65000:1:2) community", community)
		}
	}
	return nil
}

func validCommunity(community string) bool {
	parts := strings.Split(community, ":")
	bits := 16
	switch len(parts) {
	case 2:
	case 3:
		bits = 32
	default:
		return false
	}
	for _, part := range parts {
		if _, err := strconv.ParseUint(part, 10, bits); err != nil {
			return false
		}
	}
	return true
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
		Latitude:    r.Latitude,
		Longitude:   r.Longitude,
		IsEnabled:   r.IsEnabled,
		IsCanary:    r.IsCanary,

		BgpCommunities: append([]string{}, r.BgpCommunities...),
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
		Latitude:    r.Latitude,
		Longitude:   r.Longitude,
		IsEnabled:   r.IsEnabled,
		IsCanary:    r.IsCanary,
		HasToken:    r.TokenHash != "",

		BgpCommunities: r.BgpCommunities,
	}
}
