package job

// Report is the per-job summary returned to researchers (guide, Stage E).
type Report struct {
	JobID          string           `json:"job_id"`
	DatasetVersion int              `json:"dataset_version"`
	Counts         Counts           `json:"counts"`
	Config         ProcessingConfig `json:"config"`
	OutputKeys     []string         `json:"output_keys"`
	Status         Status           `json:"status"`
}
