// Package migrations exposes the top-level SQL migrations to the K3 Job.
package migrations

import "embed"

//go:embed *.up.sql
var SQL embed.FS

const LeaseNonceVersion = 27

// BaseVersions excludes campaign-only migrations.
func BaseVersions() []int {
	versions := make([]int, 0, 24)
	for version := 1; version <= 23; version++ {
		versions = append(versions, version)
	}
	return append(versions, LeaseNonceVersion)
}
