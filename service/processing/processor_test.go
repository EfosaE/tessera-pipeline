package processing_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/EfosaE/tessera-pipeline/domain/document"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/service/processing"
)

func TestProcess(t *testing.T) {
	p := processing.New(job.ProcessingConfig{MinLength: 10, NormaliseWhitespace: true})

	tests := []struct {
		name string
		rec  document.Record
		want document.Outcome
	}{
		{"valid", document.Record{ID: "d1", Text: "The quick brown fox jumps."}, document.OutcomeAccepted},
		{"whitespace cleaned", document.Record{ID: "d2", Text: "  Distributed systems   are hard.  "}, document.OutcomeAccepted},
		{"empty text", document.Record{ID: "d3", Text: ""}, document.OutcomeInvalid},
		{"missing text", document.Record{ID: "d5"}, document.OutcomeInvalid},
		{"missing id", document.Record{Text: "Some long enough text"}, document.OutcomeInvalid},
		{"too short", document.Record{ID: "d6", Text: "Hi"}, document.OutcomeFiltered},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, p.Process(tc.rec).Outcome)
		})
	}
}

func TestNormalisedDuplicatesShareAHash(t *testing.T) {
	p := processing.New(job.DefaultConfig())
	a := p.Process(document.Record{ID: "d2", Text: "  Distributed systems   are hard.  "})
	b := p.Process(document.Record{ID: "d8", Text: "Distributed systems are hard."})
	assert.NotEmpty(t, a.Hash)
	assert.Equal(t, a.Hash, b.Hash)
}

func TestParseLine(t *testing.T) {
	_, err := processing.ParseLine([]byte(`{"id":"d1","text":"hello world"}`))
	assert.NoError(t, err)

	_, err = processing.ParseLine([]byte(`{this line is broken json`))
	assert.Error(t, err)
}
