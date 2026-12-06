// Package version is a PLACEHOLDER for Milestone 5 (immutable dataset versions).
package version

import "time"

// DatasetVersion is an immutable output produced from a source dataset and a
// recorded processing configuration. Version 1 is never modified when
// version 2 is produced.
type DatasetVersion struct {
	DatasetID  string
	Number     int
	JobID      string
	OutputKeys []string
	CreatedAt  time.Time
}
