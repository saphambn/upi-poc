package loadgen

import (
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"sort"

	"github.com/mdp/upi-poc-sim/internal/config"
)

// bankPicker draws (remitter, beneficiary) pairs from a fixed joint distribution J that is symmetric:
// J(r,b) == J(b,r). A symmetric J has equal row and column sums, so every bank is chosen as beneficiary
// exactly as often as it is chosen as remitter and, with the amount drawn independently of the pair, its
// expected net debit stays at zero. Drawing the remitter from the scenario distribution and the
// beneficiary independently (the previous behaviour) made money flow steadily from the popular banks
// to the others until the popular banks hit capMinor and most of the load ended in LIMIT_EXCEEDED.
//
// J keeps the scenario's remitter distribution (zipf / uniform, hotBank + hotShare) exactly and the
// share of cross-home pairs equals crossHomeRatio when that is achievable. Self-pairs are never drawn.
type bankPicker struct {
	pairs      []bankPair
	cum        []float64
	crossRatio float64 // share of cross-home pairs actually realised by J
}

type bankPair struct {
	rem, ben string
	p        float64
}

const (
	fitTolerance = 1e-12
	fitMaxIter   = 200000
)

func newBankPicker(m *config.HomeDCMap, d config.ScenarioBankDist, crossHomeRatio float64) (*bankPicker, error) {
	banks := make([]string, 0, len(m.Banks))
	for b := range m.Banks {
		banks = append(banks, b)
	}
	sort.Strings(banks)
	if len(banks) < 2 {
		return nil, fmt.Errorf("need at least 2 banks, have %d", len(banks))
	}
	home := make([]string, len(banks))
	for i, b := range banks {
		home[i] = m.Banks[b].HomeDC
	}

	p, err := remitterWeights(banks, home, m.DCs, d)
	if err != nil {
		return nil, err
	}
	for i, pi := range p {
		// In a balanced flow a bank receives exactly what it sends, and it can only receive from the
		// other banks, so no bank may originate half of the traffic or more.
		if pi > 0.5+1e-9 {
			return nil, fmt.Errorf("%s would originate %.1f%% of transactions; a balanced flow needs every bank at or below 50%%", banks[i], pi*100)
		}
	}

	target := math.Min(math.Max(crossHomeRatio, 0), 1)
	j, cross, err := fitCrossRatio(p, home, target)
	if err != nil {
		return nil, err
	}
	if math.Abs(cross-target) > 1e-3 {
		log.Printf("loadgen: crossHomeRatio %.3f not achievable with this bank distribution and home map; using %.3f", crossHomeRatio, cross)
	}

	bp := &bankPicker{crossRatio: cross}
	total := 0.0
	for r := range banks {
		for b := range banks {
			if j[r][b] <= 0 {
				continue
			}
			total += j[r][b]
			bp.pairs = append(bp.pairs, bankPair{rem: banks[r], ben: banks[b], p: j[r][b]})
			bp.cum = append(bp.cum, total)
		}
	}
	if len(bp.pairs) == 0 || total <= 0 {
		return nil, fmt.Errorf("no valid remitter/beneficiary pair")
	}
	for i := range bp.cum {
		bp.cum[i] /= total
		bp.pairs[i].p /= total
	}
	return bp, nil
}

// PickPair returns a remitter and a different beneficiary bank. Safe for concurrent use.
func (bp *bankPicker) PickPair() (string, string) {
	i := sort.SearchFloat64s(bp.cum, rand.Float64())
	if i >= len(bp.pairs) {
		i = len(bp.pairs) - 1
	}
	return bp.pairs[i].rem, bp.pairs[i].ben
}

// remitterWeights returns the scenario's remitter distribution over banks (sorted by name), summing to 1.
// zipf: P(rank k) proportional to (1+k)^-s. Ranks are dealt round-robin across home DCs (dcOrder, banks
// by name within a DC: BANK01, BANK05, BANK09, BANK02, ... for the PoC map), so the skew is between banks
// and not between sites. Ranking by name alone gave the four SG banks ~70% of all transactions; a
// balanced flow could then reach at most ~59% cross-home pairs instead of the scenario's 70%.
// hotBank: that bank gets hotShare, the others share the rest by the base distribution.
func remitterWeights(banks, home, dcOrder []string, d config.ScenarioBankDist) ([]float64, error) {
	hot := -1
	if d.HotBank != "" && d.HotShare > 0 {
		for i, b := range banks {
			if b == d.HotBank {
				hot = i
			}
		}
		if hot < 0 {
			return nil, fmt.Errorf("hotBank %s is not in the home DC map", d.HotBank)
		}
		if d.HotShare >= 1 {
			return nil, fmt.Errorf("hotShare must be below 1, got %v", d.HotShare)
		}
	}
	s := d.ZipfS
	if s <= 1.0 {
		s = 1.1
	}

	ranked := interleaveByDC(banks, home, dcOrder, hot)
	p := make([]float64, len(banks))
	rest := 1.0
	if hot >= 0 {
		p[hot] = d.HotShare
		rest -= d.HotShare
	}
	sum := 0.0
	for k, i := range ranked {
		w := 1.0
		if d.Distribution == "zipf" {
			w = math.Pow(float64(1+k), -s)
		}
		p[i] = w
		sum += w
	}
	for _, i := range ranked {
		p[i] = p[i] / sum * rest
	}
	return p, nil
}

// interleaveByDC returns bank indexes (excluding skip) in rank order: first bank of each DC, then the
// second of each DC, and so on. DCs follow dcOrder, then any other DC by name.
func interleaveByDC(banks, home, dcOrder []string, skip int) []int {
	byDC := map[string][]int{}
	for i := range banks {
		if i != skip {
			byDC[home[i]] = append(byDC[home[i]], i)
		}
	}
	var dcs []string
	seen := map[string]bool{}
	for _, dc := range dcOrder {
		if _, ok := byDC[dc]; ok && !seen[dc] {
			dcs = append(dcs, dc)
			seen[dc] = true
		}
	}
	var extra []string
	for dc := range byDC {
		if !seen[dc] {
			extra = append(extra, dc)
		}
	}
	sort.Strings(extra)
	dcs = append(dcs, extra...)

	var out []int
	for round := 0; len(out) < len(banks)-btoi(skip >= 0); round++ {
		for _, dc := range dcs {
			if round < len(byDC[dc]) {
				out = append(out, byDC[dc][round])
			}
		}
	}
	return out
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// fitCrossRatio finds the symmetric J with row sums p whose cross-home share is closest to target.
// J(r,b) = x_r * x_b * K(r,b), with K = t for cross-home pairs and 1-t for other same-home pairs;
// the cross share grows with t, so t is found by bisection.
func fitCrossRatio(p []float64, home []string, target float64) ([][]float64, float64, error) {
	eval := func(t float64) ([][]float64, float64, error) {
		j, err := symmetricFit(p, kernel(home, t))
		if err != nil {
			return nil, 0, err
		}
		return j, crossShare(j, home), nil
	}

	const eps = 1e-9
	switch {
	case target <= 0:
		if j, err := symmetricFit(p, kernel(home, 0)); err == nil {
			return j, 0, nil
		}
	case target >= 1:
		if j, err := symmetricFit(p, kernel(home, 1)); err == nil {
			return j, 1, nil
		}
	}

	jLo, fLo, err := eval(eps)
	if err != nil {
		return nil, 0, err
	}
	jHi, fHi, err := eval(1 - eps)
	if err != nil {
		return nil, 0, err
	}
	if target <= fLo {
		return jLo, fLo, nil
	}
	if target >= fHi {
		return jHi, fHi, nil
	}
	lo, hi := eps, 1-eps
	var best [][]float64
	bestF := 0.0
	for it := 0; it < 100; it++ {
		mid := (lo + hi) / 2
		j, f, err := eval(mid)
		if err != nil {
			return nil, 0, err
		}
		best, bestF = j, f
		if math.Abs(f-target) < 1e-9 {
			break
		}
		if f < target {
			lo = mid
		} else {
			hi = mid
		}
	}
	return best, bestF, nil
}

func kernel(home []string, t float64) [][]float64 {
	n := len(home)
	k := make([][]float64, n)
	for r := 0; r < n; r++ {
		k[r] = make([]float64, n)
		for b := 0; b < n; b++ {
			switch {
			case r == b:
			case home[r] != home[b]:
				k[r][b] = t
			default:
				k[r][b] = 1 - t
			}
		}
	}
	return k
}

// symmetricFit scales K symmetrically (J = diag(x) K diag(x)) so that row sums equal p,
// using the damped fixed point x_r <- sqrt(x_r * p_r / (K x)_r).
func symmetricFit(p []float64, k [][]float64) ([][]float64, error) {
	n := len(p)
	x := make([]float64, n)
	copy(x, p)
	kx := make([]float64, n)
	residual := math.Inf(1)
	for it := 0; it < fitMaxIter; it++ {
		residual = 0
		for r := 0; r < n; r++ {
			kx[r] = 0
			for b := 0; b < n; b++ {
				kx[r] += k[r][b] * x[b]
			}
			if p[r] > 0 && kx[r] <= 0 {
				return nil, fmt.Errorf("bank #%d has no allowed counterparty", r)
			}
			residual = math.Max(residual, math.Abs(x[r]*kx[r]-p[r]))
		}
		if residual < fitTolerance {
			break
		}
		for r := 0; r < n; r++ {
			if p[r] == 0 {
				x[r] = 0
				continue
			}
			x[r] = math.Sqrt(x[r] * p[r] / kx[r])
			if math.IsNaN(x[r]) || math.IsInf(x[r], 0) {
				return nil, fmt.Errorf("cannot balance remitter and beneficiary shares (diverged)")
			}
		}
	}
	if !(residual <= 1e-9) { // also catches NaN
		return nil, fmt.Errorf("cannot balance remitter and beneficiary shares (residual %.2e)", residual)
	}
	j := make([][]float64, n)
	for r := 0; r < n; r++ {
		j[r] = make([]float64, n)
		for b := 0; b < n; b++ {
			j[r][b] = x[r] * x[b] * k[r][b]
		}
	}
	return j, nil
}

func crossShare(j [][]float64, home []string) float64 {
	cross, total := 0.0, 0.0
	for r := range j {
		for b := range j[r] {
			total += j[r][b]
			if home[r] != home[b] {
				cross += j[r][b]
			}
		}
	}
	if total == 0 {
		return 0
	}
	return cross / total
}
