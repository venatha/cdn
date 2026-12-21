package anycastprefixes

import (
	"cdn/pkg/database"
	"errors"
	"net/netip"

	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func normalisePrefix(raw string) (string, error) {
	prefix, err := netip.ParsePrefix(raw)
	if err != nil || prefix.Addr().Is4In6() {
		return "", errors.New("prefix must be an IPv4 or IPv6 CIDR, e.g. 192.0.2.0/24")
	}
	return prefix.Masked().String(), nil
}

func prefixResponse(p database.AnycastPrefix) cdnStructs.AnycastPrefixResponse {
	return cdnStructs.AnycastPrefixResponse{
		Id:        p.Id,
		Prefix:    p.Prefix,
		CreatedAt: p.CreatedAt,
	}
}
