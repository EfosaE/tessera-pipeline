package batching_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/EfosaE/tessera-pipeline/service/batching"
)

func TestSplit(t *testing.T) {
	got, err := batching.Split(10, 4)
	require.NoError(t, err)
	assert.Equal(t, []batching.Range{
		{Index: 0, StartLine: 1, EndLine: 4},
		{Index: 1, StartLine: 5, EndLine: 8},
		{Index: 2, StartLine: 9, EndLine: 10},
	}, got)
}

func TestSplitEdgeCases(t *testing.T) {
	got, err := batching.Split(0, 4)
	require.NoError(t, err)
	assert.Empty(t, got)

	_, err = batching.Split(10, 0)
	assert.Error(t, err)

	got, _ = batching.Split(8, 4) // exact multiple: no empty trailing batch
	assert.Len(t, got, 2)
}
