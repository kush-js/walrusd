package litestream

import (
	"testing"

	"walrusd/replica"
)

func TestManifestNeedsCompaction(t *testing.T) {
	filesAt := func(levels ...int) []replica.File {
		files := make([]replica.File, len(levels))
		for i, level := range levels {
			files[i].Level = level
		}
		return files
	}
	tests := []struct {
		name      string
		files     []replica.File
		threshold int
		want      bool
	}{
		{"empty", nil, 2, false},
		{"below threshold", filesAt(0, 0), 2, false},
		{"level zero over", filesAt(0, 0, 0), 2, true},
		{"higher level over", filesAt(0, 1, 1, 1), 2, true},
		{"top level ignored", filesAt(8, 8, 8), 2, false},
		{"snapshot ignored", filesAt(9, 9, 9), 2, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ManifestNeedsCompaction(tt.files, tt.threshold); got != tt.want {
				t.Fatalf("ManifestNeedsCompaction(%v, %d) = %v, want %v", tt.files, tt.threshold, got, tt.want)
			}
		})
	}
}
