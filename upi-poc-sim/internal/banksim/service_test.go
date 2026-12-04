package banksim

import (
	"math"
	"sort"
	"testing"
)

func TestSampleLogNormalMatchesQuantiles(t *testing.T) {
	const n = 5000
	samples := make([]float64, n)
	for i := 0; i < n; i++ {
		samples[i] = float64(SampleLogNormal(30, 120).Microseconds()) / 1000.0
	}
	sort.Float64s(samples)
	p50 := samples[int(0.50*n)]
	p99 := samples[int(0.99*n)]
	if math.Abs(p50-30) > 4 {
		t.Fatalf("expected p50 near 30ms, got %.2f", p50)
	}
	if math.Abs(p99-120) > 25 {
		t.Fatalf("expected p99 near 120ms, got %.2f", p99)
	}
}

func TestTableNameValidation(t *testing.T) {
	tbl, err := TableName("BANK05")
	if err != nil || tbl != "ledger_bank05" {
		t.Fatalf("unexpected table name: %q err=%v", tbl, err)
	}
	if _, err := TableName("BANK05; DROP TABLE"); err == nil {
		t.Fatalf("expected error on unsafe bank name")
	}
}
