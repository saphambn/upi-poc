package probe

import "testing"

func TestComputeOneWayLagMs(t *testing.T) {
	if got := ComputeOneWayLagMs(1_000_000, 13_500_000, 0); got != 12.5 {
		t.Fatalf("expected 12.5ms, got %v", got)
	}
	if got := ComputeOneWayLagMs(10_000_000, 12_000_000, 5.0); got != 0 {
		t.Fatalf("expected clamped 0ms, got %v", got)
	}
}
