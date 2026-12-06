// Package document defines the canonical record every input format is
// converted into (see "ingestion adapters" in the README).
// This struct is the contract between adapters and the rest of the platform.
package document

// Record is one document: one line of canonical JSONL.
type Record struct {
	ID       string         `json:"id"`
	Text     string         `json:"text"`
	Source   string         `json:"source,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

// Outcome says what happened to a record. Every input record must end up in
// exactly one outcome so that accepted+duplicate+invalid+filtered == input.
type Outcome string

const (
	OutcomeAccepted  Outcome = "ACCEPTED"
	OutcomeDuplicate Outcome = "DUPLICATE"
	OutcomeInvalid   Outcome = "INVALID"
	OutcomeFiltered  Outcome = "FILTERED"
)
