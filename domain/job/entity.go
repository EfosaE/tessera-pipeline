// Package job models one request to prepare one dataset under one configuration.
package job

import "time"

type Status string

const (
	StatusAccepted  Status = "ACCEPTED"
	StatusQueued    Status = "QUEUED"
	StatusRunning   Status = "RUNNING"
	StatusCompleted Status = "COMPLETED"
	StatusFailed    Status = "FAILED"
)

// ProcessingConfig is stored with the job so a result can be reproduced later.
type ProcessingConfig struct {
	MinLength           int  `json:"min_length"`
	MaxLength           int  `json:"max_length"` // 0 = no maximum
	NormaliseWhitespace bool `json:"normalise_whitespace"`
	BatchSize           int  `json:"batch_size"`
}

func DefaultConfig() ProcessingConfig {
	return ProcessingConfig{MinLength: 10, NormaliseWhitespace: true, BatchSize: 1000}
}

// Counts tracks what happened to documents. Used per batch and per job.
type Counts struct {
	Input     int64 `json:"input_count"`
	Accepted  int64 `json:"accepted_count"`
	Duplicate int64 `json:"duplicate_count"`
	Invalid   int64 `json:"invalid_count"`
	Filtered  int64 `json:"filtered_count"`
}

func (c Counts) Add(o Counts) Counts {
	return Counts{
		Input:     c.Input + o.Input,
		Accepted:  c.Accepted + o.Accepted,
		Duplicate: c.Duplicate + o.Duplicate,
		Invalid:   c.Invalid + o.Invalid,
		Filtered:  c.Filtered + o.Filtered,
	}
}

// Balanced reports whether every input document is accounted for.
func (c Counts) Balanced() bool {
	return c.Accepted+c.Duplicate+c.Invalid+c.Filtered == c.Input
}

type Job struct {
	ID        string
	DatasetID string
	Status    Status
	Config    ProcessingConfig
	Counts    Counts
	Version   int // dataset version this job produces (Milestone 5)
	Error     string
	CreatedAt time.Time
	UpdatedAt time.Time
}
