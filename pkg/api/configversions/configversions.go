package configversions

import (
	"cdn/pkg/database"
	"cdn/pkg/snapshot/snapshotv1"

	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
	"google.golang.org/protobuf/proto"
)

// versionResponse lists what a version changed by name; it never includes certificate contents.
func versionResponse(v database.ConfigVersion) (cdnStructs.ConfigVersionResponse, error) {
	var delta snapshotv1.Delta
	if err := proto.Unmarshal(v.Delta, &delta); err != nil {
		return cdnStructs.ConfigVersionResponse{}, err
	}
	response := cdnStructs.ConfigVersionResponse{
		Version:              v.Version,
		FromVersion:          delta.FromVersion,
		UpsertedDomains:      []string{},
		DeletedDomains:       delta.DeletedDomains,
		UpsertedCertificates: []string{},
		DeletedCertificates:  delta.DeletedCertificates,
		CreatedAt:            v.CreatedAt,
		PromotedAt:           v.PromotedAt,
	}
	for _, d := range delta.UpsertedDomains {
		response.UpsertedDomains = append(response.UpsertedDomains, d.Hostname)
	}
	for _, c := range delta.UpsertedCertificates {
		response.UpsertedCertificates = append(response.UpsertedCertificates, c.Hostname)
	}
	if response.DeletedDomains == nil {
		response.DeletedDomains = []string{}
	}
	if response.DeletedCertificates == nil {
		response.DeletedCertificates = []string{}
	}
	return response, nil
}
