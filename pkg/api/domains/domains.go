package domains

import (
	"cdn/pkg/database"
	"cdn/pkg/netguard"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
	"golang.org/x/net/publicsuffix"
)

const maxSeconds = 365 * 24 * 60 * 60

var (
	labelPattern      = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	extensionPattern  = regexp.MustCompile(`^\.[a-z0-9]{1,16}$`)
	hostHeaderPattern = regexp.MustCompile(`^[a-z0-9.-]{1,253}(:[0-9]{1,5})?$`)
)

// getDomain loads the domain in the URL for the resolved account, writing the error response if it can't.
func (a *Api) getDomain(c *gin.Context, failMessage string) (*database.DomainWithZone, bool) {
	e := a.AuditEntry(c)
	domainId := c.Param("id")
	if _, err := uuid.Parse(domainId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid domain ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid domain ID")
		return nil, false
	}
	e.Target = &auditv1.Target{Type: "domain", Id: domainId}

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return nil, false
	}
	e.Account = accountName

	domain, err := a.Database().GetDomain(accountName, domainId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Domain not found")
		a.ReturnJson(c, http.StatusNotFound, "Domain not found")
		return nil, false
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain")
		a.ReturnJson(c, http.StatusInternalServerError, failMessage)
		return nil, false
	}
	e.Target.Name = domain.Hostname
	return domain, true
}

// normaliseHostname returns the hostname and the main domain (zone name) it belongs to.
func normaliseHostname(hostname string) (string, string, error) {
	hostname = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
	if len(hostname) > 253 {
		return "", "", errors.New("hostname is too long")
	}
	name := strings.TrimPrefix(hostname, "*.")
	for _, label := range strings.Split(name, ".") {
		if !labelPattern.MatchString(label) {
			return "", "", errors.New("hostname must be a valid domain, wildcards only as *.example.com, internationalised names must use punycode")
		}
	}
	suffix, icann := publicsuffix.PublicSuffix(name)
	if !icann && !strings.Contains(suffix, ".") {
		return "", "", errors.New("hostname must use a known top-level domain")
	}
	main, err := publicsuffix.EffectiveTLDPlusOne(name)
	if err != nil {
		return "", "", errors.New("hostname must be within a domain such as example.com")
	}
	return hostname, main, nil
}

func validateOrigin(origin cdnStructs.DomainOrigin) (cdnStructs.DomainOrigin, error) {
	u, err := url.Parse(strings.TrimSpace(origin.Url))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return origin, errors.New("origin url must be http:// or https:// followed by a host")
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return origin, errors.New("origin url must not contain credentials, a path or a query")
	}
	if port := u.Port(); port != "" {
		if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
			return origin, errors.New("origin url has an invalid port")
		}
	}
	host := strings.ToLower(u.Hostname())
	if ip, err := netip.ParseAddr(host); err == nil {
		if !netguard.Public(ip) {
			return origin, errors.New("origin must not be a private, loopback or reserved address")
		}
	} else if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return origin, errors.New("origin must not be a private, loopback or reserved address")
	}
	origin.Url = u.Scheme + "://" + strings.ToLower(u.Host)

	origin.HostHeader = strings.ToLower(strings.TrimSpace(origin.HostHeader))
	if origin.HostHeader != "" && !hostHeaderPattern.MatchString(origin.HostHeader) {
		return origin, errors.New("origin host_header must be a hostname")
	}
	return origin, nil
}

func validateCache(cache cdnStructs.DomainCache) (cdnStructs.DomainCache, error) {
	if len(cache.Extensions) > 50 {
		return cache, errors.New("extensions has more than 50 entries")
	}
	extensions := []string{}
	for _, ext := range cache.Extensions {
		ext = strings.ToLower(strings.TrimSpace(ext))
		if !extensionPattern.MatchString(ext) {
			return cache, errors.New("extensions must look like .css")
		}
		extensions = append(extensions, ext)
	}
	cache.Extensions = extensions
	if cache.DefaultTtl < 0 || cache.DefaultTtl > maxSeconds {
		return cache, errors.New("default_ttl must be between 0 and 31536000 seconds")
	}
	if cache.MaxBytes < 0 {
		return cache, errors.New("max_bytes must not be negative")
	}
	for _, v := range []*int{cache.StaleIfError, cache.StaleWhileRevalidate} {
		if v != nil && (*v < 0 || *v > maxSeconds) {
			return cache, errors.New("stale windows must be between 0 and 31536000 seconds")
		}
	}
	return cache, nil
}

func domainStatus(zoneStatus string) string {
	switch zoneStatus {
	case database.ZoneVerified, database.ZoneFailing:
		return "active"
	default:
		return zoneStatus
	}
}

func cacheResponse(d database.Domain) cdnStructs.DomainCache {
	extensions := []string(d.CacheExtensions)
	if extensions == nil {
		extensions = []string{}
	}
	return cdnStructs.DomainCache{
		Enabled:              d.CacheEnabled,
		Extensions:           extensions,
		DefaultTtl:           d.CacheDefaultTtl,
		MaxBytes:             d.CacheMaxBytes,
		StaleIfError:         d.CacheStaleIfError,
		StaleWhileRevalidate: d.CacheStaleWhileRevalidate,
		Generation:           d.Generation,
	}
}

func certificateResponse(cert database.Certificate) *cdnStructs.CertificateResponse {
	return &cdnStructs.CertificateResponse{
		Issuer:    cert.Issuer,
		Sans:      cert.Sans,
		NotAfter:  cert.NotAfter,
		CreatedAt: cert.CreatedAt,
	}
}

func (a *Api) domainResponses(domains []database.DomainWithZone) ([]cdnStructs.DomainResponse, error) {
	responses := []cdnStructs.DomainResponse{}
	if len(domains) == 0 {
		return responses, nil
	}
	ids := make([]string, len(domains))
	for i, d := range domains {
		ids[i] = d.Id
	}
	regions, err := a.Database().GetDomainRegions(ids)
	if err != nil {
		return nil, err
	}
	certs, err := a.Database().GetCertificates(ids)
	if err != nil {
		return nil, err
	}

	for _, d := range domains {
		response := cdnStructs.DomainResponse{
			Id:       d.Id,
			Hostname: d.Hostname,
			ZoneId:   d.ZoneId,
			Status:   domainStatus(d.ZoneStatus),
			Origin: cdnStructs.DomainOrigin{
				Url:        d.OriginUrl,
				HostHeader: d.OriginHostHeader,
				SkipVerify: d.OriginSkipVerify,
			},
			Cache:     cacheResponse(d.Domain),
			Regions:   regionResponses(regions[d.Id]),
			CreatedAt: d.CreatedAt,
			UpdatedAt: d.UpdatedAt,
		}
		if cert, ok := certs[d.Id]; ok {
			response.Certificate = certificateResponse(cert)
		}
		responses = append(responses, response)
	}
	return responses, nil
}

func (a *Api) domainResponse(d database.DomainWithZone) (cdnStructs.DomainResponse, error) {
	responses, err := a.domainResponses([]database.DomainWithZone{d})
	if err != nil {
		return cdnStructs.DomainResponse{}, err
	}
	return responses[0], nil
}

func regionResponses(regions []database.Region) []cdnStructs.DomainRegion {
	responses := []cdnStructs.DomainRegion{}
	for _, r := range regions {
		responses = append(responses, cdnStructs.DomainRegion{Id: r.Id, Code: r.Code, Name: r.Name, IsEnabled: r.IsEnabled})
	}
	return responses
}
