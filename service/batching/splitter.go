// Package batching decides how a dataset's lines are divided into batches.
// Because the canonical format is JSONL, batching is just counting lines.
package batching

import "fmt"

// Range is a 1-based, inclusive span of lines.
type Range struct {
	Index     int
	StartLine int64
	EndLine   int64
}

// Split divides totalLines into ranges of at most batchSize lines.
// Split(10, 4) -> [1-4] [5-8] [9-10].
func Split(totalLines int64, batchSize int) ([]Range, error) {
	if batchSize <= 0 {
		return nil, fmt.Errorf("batch size must be positive, got %d", batchSize)
	}
	if totalLines <= 0 {
		return nil, nil
	}
	var out []Range
	size := int64(batchSize)
	for start, i := int64(1), 0; start <= totalLines; start, i = start+size, i+1 {
		end := start + size - 1
		if end > totalLines {
			end = totalLines
		}
		out = append(out, Range{Index: i, StartLine: start, EndLine: end})
	}
	return out, nil
}
