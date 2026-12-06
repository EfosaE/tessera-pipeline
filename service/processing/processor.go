// Package processing holds the pure, stateless document rules:
// parse -> validate -> normalise -> filter -> hash.
//
// It deliberately knows nothing about Postgres, Kafka or files. That is why
// it is fully implemented and unit-tested already: it is the core you will
// reuse unchanged in Milestones 1, 2 and 3.
//
// Deduplication is NOT decided here. The processor only produces the hash;
// the caller asks dedup.Repository whether this hash was seen before.
package processing

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/EfosaE/tessera-pipeline/domain/document"
	"github.com/EfosaE/tessera-pipeline/domain/job"
)

var horizontalSpace = regexp.MustCompile(`[ \t]+`)

type Processor struct {
	cfg job.ProcessingConfig
}

func New(cfg job.ProcessingConfig) *Processor { return &Processor{cfg: cfg} }

// Result is what happened to one record. Hash is only set when Outcome is
// OutcomeAccepted (i.e. "accepted so far, pending the duplicate check").
type Result struct {
	Outcome document.Outcome
	Record  document.Record
	Hash    string
	Reason  string
}

// ParseLine turns one JSONL line into a Record. A parse failure means the
// line is INVALID; it must never abort the whole batch.
func ParseLine(line []byte) (document.Record, error) {
	var rec document.Record
	if err := json.Unmarshal(line, &rec); err != nil {
		return document.Record{}, err
	}
	return rec, nil
}

// Process applies validation, normalisation and filtering to one record.
func (p *Processor) Process(rec document.Record) Result {
	if strings.TrimSpace(rec.ID) == "" {
		return invalid(rec, "missing id")
	}

	text := rec.Text
	if p.cfg.NormaliseWhitespace {
		text = Normalise(text)
	}
	if strings.TrimSpace(text) == "" {
		return invalid(rec, "missing or empty text")
	}
	if !utf8.ValidString(text) {
		return invalid(rec, "text is not valid UTF-8")
	}

	n := utf8.RuneCountInString(text)
	if p.cfg.MinLength > 0 && n < p.cfg.MinLength {
		return Result{Outcome: document.OutcomeFiltered, Record: rec, Reason: "shorter than min_length"}
	}
	if p.cfg.MaxLength > 0 && n > p.cfg.MaxLength {
		return Result{Outcome: document.OutcomeFiltered, Record: rec, Reason: "longer than max_length"}
	}

	rec.Text = text
	return Result{Outcome: document.OutcomeAccepted, Record: rec, Hash: Hash(text)}
}

// Normalise cleans line endings and runs of spaces/tabs.
// Paragraph breaks (\n) are kept. Decide later whether to collapse them too.
func Normalise(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = horizontalSpace.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}

// Hash is the stable content hash used for exact-duplicate detection.
// It hashes NORMALISED text, so "a  b" and "a b" count as duplicates.
// It is case-sensitive; lowercasing before hashing is a config decision.
func Hash(normalisedText string) string {
	sum := sha256.Sum256([]byte(normalisedText))
	return hex.EncodeToString(sum[:])
}

func invalid(rec document.Record, reason string) Result {
	return Result{Outcome: document.OutcomeInvalid, Record: rec, Reason: reason}
}

// ErrBadLine is a convenience for callers that want to wrap parse failures.
var ErrBadLine = errors.New("unparseable line")
