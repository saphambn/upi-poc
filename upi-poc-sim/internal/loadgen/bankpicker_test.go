package loadgen

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/mdp/upi-poc-sim/internal/config"
)

// The PoC home map: 12 banks, 4 per site.
func pocHomeMap() *config.HomeDCMap {
	m := &config.HomeDCMap{DCs: []string{"dc-sg", "dc-han", "dc-hl"}, Banks: map[string]config.BankHomeConfig{}}
	for i := 1; i <= 12; i++ {
		m.Banks[fmt.Sprintf("BANK%02d", i)] = config.BankHomeConfig{HomeDC: m.DCs[(i-1)/4], CapMinor: 5_000_000_000}
	}
	return m
}

var pocScenarios = map[string]struct {
	dist  config.ScenarioBankDist
	cross float64
}{
	"dev-300tps-single (zipf)":        {config.ScenarioBankDist{Distribution: "zipf", ZipfS: 1.1}, 0.70},
	"t4 / dev-multi (zipf + hot 40%)": {config.ScenarioBankDist{Distribution: "zipf", ZipfS: 1.1, HotBank: "BANK05", HotShare: 0.40}, 0.70},
	"uniform":                         {config.ScenarioBankDist{Distribution: "uniform"}, 0.70},
	// Not achievable with zipf (BANK01 alone sends ~35%, its same-site peers can receive only ~15%):
	// the share is clamped to the nearest achievable value; balance and remitter shares still hold.
	"zipf, all cross-home (clamped)": {config.ScenarioBankDist{Distribution: "zipf", ZipfS: 1.1}, 1.0},
	"zipf, all same-home (clamped)":  {config.ScenarioBankDist{Distribution: "zipf", ZipfS: 1.1}, 0.0},
}

// Exact properties of the joint distribution: each bank is beneficiary exactly as often as remitter
// (expected net debit 0), the remitter distribution is the scenario's, and the cross-home share holds.
func TestBankPickerJointIsBalanced(t *testing.T) {
	m := pocHomeMap()
	for name, sc := range pocScenarios {
		t.Run(name, func(t *testing.T) {
			bp, err := newBankPicker(m, sc.dist, sc.cross)
			if err != nil {
				t.Fatal(err)
			}
			out, in := map[string]float64{}, map[string]float64{}
			for _, pr := range bp.pairs {
				if pr.rem == pr.ben {
					t.Fatalf("self pair %s", pr.rem)
				}
				out[pr.rem] += pr.p
				in[pr.ben] += pr.p
			}
			banks := sortedBanks(m)
			want, _ := remitterWeights(banks, homesOf(m, banks), m.DCs, sc.dist)
			for i, b := range banks {
				if math.Abs(out[b]-in[b]) > 1e-9 {
					t.Errorf("%s: remitter share %.6f != beneficiary share %.6f", b, out[b], in[b])
				}
				if math.Abs(out[b]-want[i]) > 1e-9 {
					t.Errorf("%s: remitter share %.6f, scenario wants %.6f", b, out[b], want[i])
				}
			}
			switch {
			case strings.HasSuffix(name, "(clamped)"):
				if math.Abs(bp.crossRatio-sc.cross) < 1e-6 {
					t.Errorf("expected the cross-home share to be clamped away from %.2f, got %.4f", sc.cross, bp.crossRatio)
				}
			case math.Abs(bp.crossRatio-sc.cross) > 1e-6:
				t.Errorf("cross-home share %.6f, want %.2f", bp.crossRatio, sc.cross)
			}
		})
	}
}

// Sampling check at the dev-300tps-single settings: per bank, the number of times it is beneficiary
// matches the number of times it is remitter (no systematic drift; the old picker had BANK01 sending
// ~27% of all transactions net, which pushed it to the cap within minutes), and 70% of pairs are cross-home.
func TestBankPickerSampledFlowHasNoDrift(t *testing.T) {
	m := pocHomeMap()
	bp, err := newBankPicker(m, pocScenarios["dev-300tps-single (zipf)"].dist, 0.70)
	if err != nil {
		t.Fatal(err)
	}
	const n = 1_000_000
	net := map[string]int{}
	cross := 0
	for i := 0; i < n; i++ {
		rem, ben := bp.PickPair()
		net[rem]++
		net[ben]--
		if m.Banks[rem].HomeDC != m.Banks[ben].HomeDC {
			cross++
		}
	}
	// Standard deviation of net/n is at most sqrt(2*0.36/n) ~ 0.00085; 0.005 is ~6 sigma.
	for b, v := range net {
		if d := math.Abs(float64(v)) / n; d > 0.005 {
			t.Errorf("%s: net share %.4f of all transactions, want ~0", b, d)
		}
	}
	if f := float64(cross) / n; math.Abs(f-0.70) > 0.005 {
		t.Errorf("cross-home share %.4f, want 0.70", f)
	}
}

func TestBankPickerRejectsUnbalanceableShares(t *testing.T) {
	m := pocHomeMap()
	if _, err := newBankPicker(m, config.ScenarioBankDist{Distribution: "zipf", HotBank: "BANK05", HotShare: 0.6}, 0.7); err == nil {
		t.Fatal("hotShare 0.6 cannot be balanced (a bank cannot receive more than all others send); want error")
	}
	if _, err := newBankPicker(m, config.ScenarioBankDist{Distribution: "zipf", HotBank: "BANK99", HotShare: 0.3}, 0.7); err == nil {
		t.Fatal("unknown hotBank must be rejected")
	}
}

// Two banks in different DCs (as in small test maps): only cross-home pairs exist, the requested
// same-home share is clamped instead of failing the run.
func TestBankPickerClampsUnreachableCrossRatio(t *testing.T) {
	m := &config.HomeDCMap{DCs: []string{"dc-sg", "dc-han"}, Banks: map[string]config.BankHomeConfig{
		"BANK01": {HomeDC: "dc-sg"}, "BANK05": {HomeDC: "dc-han"}}}
	bp, err := newBankPicker(m, config.ScenarioBankDist{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if bp.crossRatio != 1 {
		t.Fatalf("crossRatio %.3f, want 1", bp.crossRatio)
	}
	for i := 0; i < 100; i++ {
		if rem, ben := bp.PickPair(); rem == ben {
			t.Fatal("self pair")
		}
	}
}

// Zipf ranks are spread across sites: the hottest bank of each site comes before any site's second.
func TestRemitterZipfRanksInterleaveSites(t *testing.T) {
	m := pocHomeMap()
	banks := sortedBanks(m)
	p, err := remitterWeights(banks, homesOf(m, banks), m.DCs, config.ScenarioBankDist{Distribution: "zipf", ZipfS: 1.1})
	if err != nil {
		t.Fatal(err)
	}
	share := map[string]float64{}
	for i, b := range banks {
		share[b] = p[i]
	}
	order := []string{"BANK01", "BANK05", "BANK09", "BANK02", "BANK06", "BANK10", "BANK03", "BANK07", "BANK11", "BANK04", "BANK08", "BANK12"}
	for i := 1; i < len(order); i++ {
		if !(share[order[i-1]] > share[order[i]]) {
			t.Fatalf("rank order broken at %s (%.4f) -> %s (%.4f)", order[i-1], share[order[i-1]], order[i], share[order[i]])
		}
	}
	site := map[string]float64{}
	for b, v := range share {
		site[m.Banks[b].HomeDC] += v
	}
	if site["dc-sg"] > 0.55 || site["dc-hl"] < 0.15 {
		t.Fatalf("site load too skewed: %v", site)
	}
}

func homesOf(m *config.HomeDCMap, banks []string) []string {
	out := make([]string, len(banks))
	for i, b := range banks {
		out[i] = m.Banks[b].HomeDC
	}
	return out
}

func sortedBanks(m *config.HomeDCMap) []string {
	out := make([]string, 0, len(m.Banks))
	for b := range m.Banks {
		out = append(out, b)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}
