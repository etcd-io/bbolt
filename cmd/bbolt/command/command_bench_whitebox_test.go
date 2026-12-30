package command

import (
	"testing"
	"time"
)

func TestBenchResultsOpsPerSecond(t *testing.T) {
	tests := []struct {
		name    string
		ops     int64
		elapsed time.Duration
		want    int
	}{
		{"zero operations", 0, time.Second, 0},
		{"zero duration", 1, 0, 0},
		{"sub-nanosecond average", 2, time.Nanosecond, 0},
		{"one nanosecond", 1, time.Nanosecond, 1_000_000_000},
		{"one second", 1, time.Second, 1},
		{"slow operation", 1, 5 * time.Second, 0},
		{"exact average", 40_000_000, time.Second, 40_000_000},
		{"fractional average", 80_000_000, time.Second, 80_000_000},
		{"fractional throughput", 40_000_000, 1020 * time.Millisecond, 39_215_686},
		{"large operation count", 10_000_000_000, 100 * time.Second, 100_000_000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var r benchResults
			r.addCompletedOps(tt.ops)
			r.setDuration(tt.elapsed)

			if got := r.opsPerSecond(); got != tt.want {
				t.Errorf("opsPerSecond() = %d, want %d", got, tt.want)
			}
		})
	}
}
