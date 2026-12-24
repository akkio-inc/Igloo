package models

import (
	"math"
	"slices"
	"strings"
)

// The panel model learns the residual after removing a linear trend.
// The other forecasts are local to a series. Keep the fitted state, not
// the training rows, so scoring an artifact is read-only.
type forecastEngine struct {
	Signal      forecastSignal        `json:"signal"`
	Level       float64               `json:"level"`
	Trend       float64               `json:"trend"`
	Smooth      float64               `json:"smooth"`
	LastError   float64               `json:"last_error"`
	Correlation float64               `json:"correlation"`
	Season      []float64             `json:"season,omitempty"`
	Demand      *demandModel          `json:"demand,omitempty"`
	Noise       float64               `json:"noise"`
	Positive    bool                  `json:"positive,omitempty"`
	Calibration []forecastCalibration `json:"calibration"`
}

// Level is at the last training step. Waves and drivers are in target units.
type forecastSignal struct {
	Level   float64          `json:"level"`
	Slope   float64          `json:"slope"`
	Waves   []forecastWave   `json:"waves,omitempty"`
	Drivers []forecastDriver `json:"drivers,omitempty"`
}

type forecastWave struct {
	Rate float64 `json:"rate"`
	Cos  float64 `json:"cos"`
	Sin  float64 `json:"sin"`
}

type forecastDriver struct {
	Column   int     `json:"column"`
	Mean     float64 `json:"mean"`
	Weight   float64 `json:"weight"`
	Category bool    `json:"category,omitempty"`
	Level    string  `json:"level,omitempty"`
}

func (m *forecastSignal) effect(k int, ex exogAt) float64 {
	var v float64
	for _, w := range m.Waves {
		s, c := math.Sincos(w.Rate * float64(k))
		v += w.Cos*c + w.Sin*s
	}
	for _, d := range m.Drivers {
		x, cat, ok := ex(d.Column, k)
		if d.Category {
			x = 0
			if ok && cat == d.Level {
				x = 1
			}
		}
		v += d.Weight * finiteOr(x, d.Mean)
	}
	return v
}

// Bound the dense regression's dimension. The shared trees still see
// every column. Rank numeric drivers by their standardized association
// and categories by the variation between their level means.
func (s *series) signalDrivers(steps []int) []int {
	limit := min(9, max(1, len(steps)/9))
	idx := make([]int, len(s.num))
	score := make([]float64, len(idx))
	for j := range idx {
		idx[j] = j
		if len(idx) <= limit {
			continue
		}
		var n, sumX, sumY, xx, xy float64
		type group struct{ n, y float64 }
		groups := map[string]group{}
		for _, k := range steps {
			y := s.y[k] / s.st.Scale
			if s.num[j] != nil {
				x := s.num[j][k]
				if math.IsNaN(x) {
					continue
				}
				sumX += x
				xx += x * x
				xy += x * y
			} else {
				if !s.catOK[j][k] {
					continue
				}
				key := s.cat[j][k]
				g := groups[key]
				g.n++
				g.y += y
				groups[key] = g
			}
			n++
			sumY += y
		}
		if n < 2 {
			continue
		}
		if s.num[j] != nil {
			if v := xx - sumX*sumX/n; v > 0 {
				c := xy - sumX*sumY/n
				score[j] = c * c / v
			}
		} else {
			// Visit rows in time order for reproducible floating-point sums.
			for _, k := range steps {
				if s.catOK[j][k] {
					g := groups[s.cat[j][k]]
					if g.n >= 5 {
						delta := g.y/g.n - sumY/n
						score[j] += delta * delta
					}
				}
			}
		}
	}
	if len(idx) <= limit {
		return idx
	}
	slices.SortStableFunc(idx, func(i, j int) int {
		if score[i] > score[j] {
			return -1
		}
		if score[i] < score[j] {
			return 1
		}
		return 0
	})
	return idx[:limit]
}

// secondCycle looks for a repeatable wave left after the calendar,
// trend and drivers. Both halves must agree on its phase. Working on
// grid indices keeps gaps from shifting the clock.
func secondCycle(res []float64, primary int) int {
	if len(res) < 64 {
		return 0
	}
	res = res[max(0, len(res)-1152):]
	n := len(res)
	var energy, count [2]float64
	for i, y := range res {
		if math.IsNaN(y) {
			continue
		}
		j := 2 * i / n
		energy[j] += y * y
		count[j]++
	}
	if min(count[0], count[1]) < 20 || min(energy[0], energy[1]) <= 0 {
		return 0
	}
	best, score := 0, 0.
	for q := 2; q <= min(384, n/3); q++ {
		if primary > 0 && primary%q == 0 {
			continue
		}
		sn, cs := math.Sincos(2 * math.Pi / float64(q))
		c, s := 1., 0.
		var a, b [2]float64
		for i, y := range res {
			if !math.IsNaN(y) {
				j := 2 * i / n
				a[j] += y * c
				b[j] += y * s
			}
			c, s = c*cs-s*sn, s*cs+c*sn
		}
		u := a[0]*a[0] + b[0]*b[0]
		v := a[1]*a[1] + b[1]*b[1]
		if u*v <= 0 {
			continue
		}
		agree := (a[0]*a[1] + b[0]*b[1]) / math.Sqrt(u*v)
		factor := 2.
		if q == 2 {
			factor = 1
		}
		u *= factor / (energy[0] * count[0])
		v *= factor / (energy[1] * count[1])
		if agree < .8 || min(u, v) < .08 {
			continue
		}
		gain := math.Sqrt(u*v)*agree - .14 - 7/(count[0]+count[1]) - .12*float64(q)/float64(n)
		if gain > score {
			best, score = q, gain
		}
	}
	return best
}

func (s *series) residuals(m *forecastSignal) []float64 {
	ex := seriesExog(s)
	r := make([]float64, len(s.y))
	for k := range r {
		r[k] = math.NaN()
		if s.known[k] {
			r[k] = s.y[k] - (m.Level + m.Slope*float64(k-s.st.N+1) + m.effect(k, ex))
		}
	}
	return r
}

func (f *Forecaster) signal(s *series) (forecastSignal, error) {
	p := f.Freq.season()
	m, err := fitSignal(s, []int{p})
	if err != nil || s.st.Points < 64 {
		return m, err
	}
	q := secondCycle(s.residuals(&m), p)
	if q == 0 {
		q = f.Freq.secondSeason()
		if q == 0 || s.st.Points < 2*q {
			return m, nil
		}
	}
	return fitSignal(s, []int{p, q})
}

// A partially observed first or last bucket can turn a short upward
// trend into a decline. Predict both ends from the interior only. Reject
// a low endpoint only when the fit is precise and the deficit isolated.
func (f *Forecaster) trimPartial(s *series) error {
	n := len(s.y)
	if n < 5 || n > 240 {
		return nil
	}
	first, last, count := n, 0, 0
	for k := range n {
		if !s.known[k] {
			continue
		}
		if s.y[k] <= 0 {
			return nil
		}
		first, last, count = min(first, k), k, count+1
	}
	if count < 5 {
		return nil
	}
	w := s.window(0, n)
	w.known[first], w.known[last] = false, false
	f.normalize(w)
	m, err := fitSignal(w, []int{f.Freq.season()})
	if err != nil {
		return err
	}
	df := w.st.Points - 2 - 2*len(m.Waves) - len(m.Drivers)
	if df < 1 {
		return nil
	}
	var ss float64
	for _, v := range w.residuals(&m) {
		if !math.IsNaN(v) {
			ss += v * v
		}
	}
	sd := math.Sqrt(ss / float64(df))
	ex := seriesExog(s)
	for _, k := range []int{first, last} {
		dir := 1
		if k == last {
			dir = -1
		}
		next := k + dir
		for !w.known[next] {
			next += dir
		}
		pred := m.Level + m.Slope*float64(k-n+1) + m.effect(k, ex)
		miss := pred - s.y[k]
		// With few degrees of freedom, a small residual variance is
		// weak evidence. Require a larger studentized discrepancy.
		if miss > max(.12*pred, (4+8/float64(df))*sd) && s.y[k] < s.y[next]-sd {
			s.known[k] = false
		}
	}
	return nil
}

// Scrub against predictions from four disjoint held-out blocks. In
// particular a spike cannot train the trend or seasonal effect used to
// judge itself. Work in the series' own units, never a panel-wide scale.
func (f *Forecaster) scrub(s *series) error {
	const folds = 4
	n := len(s.y)
	if n < minPoints {
		return nil
	}
	type miss struct {
		k   int
		err float64
	}
	var errors []miss
	var residual []float64
	ex := seriesExog(s)
	for i := range folds {
		a, b := n*i/folds, n*(i+1)/folds
		w := s.window(0, len(s.y))
		clear(w.known[a:b])
		f.normalize(w)
		if w.st.Points < 4 {
			continue
		}
		m, err := f.signal(w)
		if err != nil {
			return err
		}
		for k := a; k < b; k++ {
			if !s.known[k] {
				continue
			}
			d := s.y[k] - m.effect(k, ex) - m.Level - m.Slope*float64(k-w.st.N+1)
			errors = append(errors, miss{k, d})
			residual = append(residual, d)
		}
	}
	if len(errors) < minPoints {
		return nil
	}
	center := quantileOf(residual, .5)
	for i := range errors {
		d := math.Abs(errors[i].err - center)
		errors[i].err, residual[i] = d, d
	}
	limit := 5 * 1.4826 * quantileOf(residual, .5)
	// Protect exact fits from roundoff, and isolated sales from being
	// mistaken for contamination in an intermittent series.
	zeros := 0
	for _, e := range errors {
		if s.y[e.k] == 0 {
			zeros++
		}
		limit = max(limit, math.Abs(s.y[e.k])*1e-10)
	}
	if zeros*4 >= len(errors) {
		return nil
	}
	slices.SortStableFunc(errors, func(a, b miss) int {
		if a.err > b.err {
			return -1
		}
		if a.err < b.err {
			return 1
		}
		return 0
	})
	for _, e := range errors[:len(errors)-2] {
		if e.err <= limit {
			break
		}
		s.known[e.k] = false
	}
	return nil
}

// For intermittent demand, model the chance of an event separately
// from its size. Keep phase effects only when they improve leave-one-out
// log likelihood over a single event rate.
type demandModel struct {
	Probability []float64 `json:"probability"`
	Sizes       []float64 `json:"sizes"`
}

func fitDemand(s *series, period int) *demandModel {
	var sizes []float64
	for k := range s.y {
		if s.known[k] && s.y[k] > 0 {
			sizes = append(sizes, s.y[k])
		}
	}
	n := s.st.Points
	if len(sizes) == 0 || float64(len(sizes)) > .82*float64(n) {
		return nil
	}
	slices.Sort(sizes)
	events := float64(len(sizes))
	prior := (events + .5) / float64(n+1)
	d := &demandModel{Probability: []float64{prior}, Sizes: sizes}
	if period < 2 || n < 3*period {
		return d
	}
	count, hit := make([]float64, period), make([]float64, period)
	for k := range s.y {
		if s.known[k] {
			count[k%period]++
			if s.y[k] > 0 {
				hit[k%period]++
			}
		}
	}
	best := 0.
	for _, strength := range []float64{1, 2, 8, 24} {
		gain := 0.
		for j, num := range count {
			den := num - 1 + strength
			if hit[j] > 0 {
				base := (events - .5) / float64(n)
				gain += hit[j] * math.Log((hit[j]-1+strength*base)/den/base)
			}
			if num > hit[j] {
				base := (events + .5) / float64(n)
				gain += (num - hit[j]) * math.Log((1-(hit[j]+strength*base)/den)/(1-base))
			}
		}
		if gain <= best {
			continue
		}
		best = gain
		d.Probability = make([]float64, period)
		for j, num := range count {
			p := (hit[j] + strength*prior) / (num + strength)
			d.Probability[j] = prior + gain/(gain+1.5)*(p-prior)
		}
	}
	return d
}

func (d *demandModel) quantile(k int, q float64) float64 {
	p := d.Probability[k%len(d.Probability)]
	if q <= 1-p {
		return 0
	}
	return sortedQuantile(d.Sizes, max(0., 1-(1-q)/p))
}

// The local estimates use the signal's calendar and exogenous effects,
// so changing a known future input moves all of them together.
func (f *Forecaster) fitEngine(s *series) (*forecastEngine, error) {
	m, err := f.signal(s)
	if err != nil {
		return nil, err
	}
	e := &forecastEngine{Signal: m, Positive: true}
	p := f.Freq.season()
	if p > 1 && p <= s.st.Points/2 {
		e.Season = make([]float64, p)
	}
	r := s.residuals(&m)
	var residual []float64
	for i, v := range r {
		if !math.IsNaN(v) {
			e.Positive = e.Positive && s.y[i] >= 0
			residual = append(residual, v)
		}
	}
	if e.Positive {
		e.Demand = fitDemand(s, p)
	}
	e.Noise = robustSigma(residual)
	if s.st.Points < minPoints {
		e.Noise = max(e.Noise, .08*s.st.NaiveSigma)
	}
	// A damped Holt filter and the exponential smoothing component of
	// Theta. Missing steps advance the level without observing a target.
	var pairs, xx, xy, yy, prev float64
	started := false
	for i, v := range r {
		if started {
			e.Level += e.Trend
			e.Trend *= holtDamping
		}
		if math.IsNaN(v) {
			continue
		}
		x := m.Level + m.Slope*float64(i-s.st.N+1) + v
		if !started {
			e.Level, e.Smooth, e.Trend = x, x, m.Slope
			started = true
		}
		delta := x - e.Level
		e.Level += .45 * delta
		e.Trend += .08 * delta
		e.Smooth += thetaAlpha * (x - e.Smooth)
		if len(e.Season) > 0 {
			e.Season[i%p] = v
		}
		if i > 0 && !math.IsNaN(r[i-1]) {
			xx += prev * prev
			xy += prev * v
			yy += v * v
			pairs++
		}
		prev = v
	}
	// Shrink weak lag-one correlations towards zero.
	if pairs >= 5 && xx*yy > 0 {
		rho := max(-.98, min(.995, xy/math.Sqrt(xx*yy)))
		e.Correlation = rho * pairs * rho * rho / (2 + pairs*rho*rho)
	}
	e.LastError = prev
	for i := len(r) - 1; i >= 0 && math.IsNaN(r[i]); i-- {
		e.LastError *= e.Correlation
	}
	return e, nil
}

const (
	holtDamping = .895
	thetaAlpha  = .25
)

// Keep the order of the components stable in saved calibration weights.
const (
	harmonicForecast = iota
	dampedForecast
	thetaForecast
	seasonalForecast
	treeForecast
	demandForecast
	forecastCount
)

type forecasts [forecastCount]float64

func (v forecasts) mix(w forecasts) float64 {
	var result float64
	for j, x := range v {
		result += x * w[j]
	}
	return result
}

func (w *forecasts) normalize() {
	var total float64
	for _, x := range w {
		total += x
	}
	for j := range w {
		w[j] /= total
	}
}

// prior weighs the forecasts before any held-out errors are seen;
// validated says that some will be.
func (e *forecastEngine) prior(st *SeriesState, validated bool) forecasts {
	w := forecasts{harmonicForecast: 1.55, dampedForecast: 1.8, thetaForecast: 1.05}
	if len(e.Season) > 0 {
		w[seasonalForecast] = .85
	}
	if st.Points >= minPoints {
		w[treeForecast] = 1
	}
	// These two flatten or halve a trend, and no held-out errors will say
	// so. Trust them less the clearer the trend is.
	if slope := math.Abs(e.Signal.Slope); !validated && slope > e.Noise {
		w[dampedForecast] *= e.Noise / slope
		w[thetaForecast] *= e.Noise / slope
	}
	if e.Demand != nil {
		w[demandForecast] = 2
	}
	w.normalize()
	return w
}

func (f *Forecaster) predictions(st *SeriesState, last int, ex exogAt) []forecasts {
	e := st.Engine
	var tree []float64
	if st.Points >= minPoints && (f.Model != nil || f.Linear != nil) {
		tree = f.path(st, last, ex)
	}
	out := make([]forecasts, last-st.N+1)
	for i := range out {
		k, h := st.N+i, float64(i+1)
		offset := e.Signal.effect(k, ex)
		base := e.Signal.Level + e.Signal.Slope*h + offset
		distance := (1 - math.Pow(holtDamping, h)) / (1 - holtDamping)
		a := forecasts{
			harmonicForecast: base + e.LastError*math.Pow(e.Correlation, h),
			dampedForecast:   e.Level + e.Trend*distance + offset,
			thetaForecast:    e.Smooth + .5*e.Signal.Slope*(h-1+1/thetaAlpha) + offset,
			seasonalForecast: base, treeForecast: base, demandForecast: base,
		}
		if n := len(e.Season); n > 0 {
			a[seasonalForecast] += e.Season[k%n]
		}
		if tree != nil {
			a[treeForecast] = f.level(st, k, tree[i])
		}
		if e.Demand != nil {
			a[demandForecast] = e.Demand.quantile(k, .5)
		}
		for j, x := range a {
			x = finiteOr(x, st.Last)
			if e.Positive {
				x = max(0., x)
			}
			a[j] = f.clamp(x)
		}
		out[i] = a
	}
	return out
}

func (f *Forecaster) fitBase(all []*series, cfg ForecastConfig) error {
	for _, s := range all {
		if f.interrupt != nil {
			if err := f.interrupt(); err != nil {
				return err
			}
		}
		if cfg.Anomaly {
			if err := f.scrub(s); err != nil {
				return err
			}
		} else if err := f.trimPartial(s); err != nil {
			return err
		}
		f.normalize(s)
		// Preserve the naive short-series contract for fast and for
		// series too short to estimate covariate effects.
		if s.st.Naive && (s.st.NaiveSigma == 0 || s.st.Points < 4 || strings.EqualFold(strings.TrimSpace(cfg.Method), "fast")) {
			continue
		}
		e, err := f.fitEngine(s)
		if err != nil {
			return err
		}
		if s.st.Naive && len(f.Exog) > 0 && len(e.Signal.Drivers) == 0 {
			continue
		}
		s.st.Naive, s.st.Engine = false, e
	}
	f.chooseFeatures(all)
	if err := f.fit(all, cfg); err != nil {
		return err
	}
	for _, s := range all {
		f.finish(s)
	}
	return nil
}

type forecastSample struct {
	p      forecasts
	y      float64
	h, age int
}

// Rolling origins for weight selection and calibration are separate
// from user-requested evaluation splits. No held-out target is used to
// select a feature, estimate a trend, interpolate a gap or scrub a fold.
func (f *Forecaster) trainPanel(all []*series, cfg ForecastConfig) error {
	const folds = 5
	samples := make(map[*series][]forecastSample, len(all))
	var residuals [][]float64
	for i := 0; i < folds; i++ {
		var train, source []*series
		for _, s := range all {
			n := len(s.y)
			// Leave at least half the history for learning multiple cycles.
			width := min(192, max(1, n/(2*folds)))
			cut := len(s.y) - (folds-i)*width
			if cut < minPoints {
				continue
			}
			w := s.window(0, cut)
			train = append(train, w)
			source = append(source, s)
		}
		if len(train) == 0 {
			continue
		}
		fold := f.panelModel()
		if err := fold.fitBase(train, cfg); err != nil {
			return err
		}
		for j, w := range train {
			if w.st.Naive || w.st.Points < minPoints {
				continue
			}
			s := source[j]
			width := (len(s.y) - w.st.N) / (folds - i)
			p := fold.predictions(w.st, w.st.N+width-1, seriesExog(s))
			for h, a := range p {
				k := w.st.N + h
				if s.known[k] {
					samples[s] = append(samples[s], forecastSample{a, s.y[k], h + 1, len(s.y) - 1 - k})
					b := horizonBucket(h + 1)
					for len(residuals) <= b {
						residuals = append(residuals, nil)
					}
					residuals[b] = append(residuals[b], (s.y[k]-a[treeForecast])/w.st.Scale)
				}
			}
		}
	}
	// Keep the shared model's pooled spread for older artifact readers.
	var pooled []float64
	var spread float64
	for _, bucket := range residuals {
		pooled = append(pooled, bucket...)
		if len(bucket) < 10 {
			bucket = pooled
		}
		spread = max(spread, robustSigma(bucket))
		f.Sigma = append(f.Sigma, spread)
	}
	if err := f.fitBase(all, cfg); err != nil {
		return err
	}
	for _, s := range all {
		if e := s.st.Engine; e != nil {
			e.calibrate(s.st, samples[s], cfg.Anomaly)
			if len(residuals) == 0 {
				spread = max(spread, e.Noise/s.st.Scale)
			}
		}
	}
	if len(residuals) == 0 {
		f.Sigma = []float64{spread}
	}
	return nil
}

// forecastCalibration is one knot on the log horizon scale. Widths are
// distances from the point in order of the 2.5, 10, 90, 97.5 percentiles.
type forecastCalibration struct {
	Horizon  int        `json:"horizon"`
	Weights  forecasts  `json:"weights"`
	Widths   [4]float64 `json:"widths"`
	Bias     float64    `json:"bias"`
	Exponent float64    `json:"exponent,omitempty"`
}

const (
	z80 = 1.2815515655446004
	z95 = 1.959963984540054
)

type weightedError struct{ value, weight float64 }
type errorDistribution []weightedError

func (d errorDistribution) sort() {
	slices.SortFunc(d, func(a, b weightedError) int {
		if a.value < b.value {
			return -1
		}
		if a.value > b.value {
			return 1
		}
		return 0
	})
}

// The weights sum to one. Interpolate between the midpoints of the
// probability masses, so a single observation never creates a jump.
func (d errorDistribution) quantile(q float64) float64 {
	var sum, prev float64
	for i, x := range d {
		mid := sum + .5*x.weight
		if mid >= q {
			if i == 0 || mid <= prev {
				return x.value
			}
			return d[i-1].value + (x.value-d[i-1].value)*(q-prev)/(mid-prev)
		}
		sum += x.weight
		prev = mid
	}
	return d[len(d)-1].value
}

// Nearby horizons and more recent observations get more weight.
// Count independent target steps rather than treating a long recursive
// path as equally many independent forecasts.
func sampleWeights(rows []forecastSample, h int) ([]float64, float64) {
	w := make([]float64, len(rows))
	var sum, ss, hsum float64
	for i, r := range rows {
		d := math.Log((float64(r.h) + .75) / (float64(h) + .75))
		age := math.Exp(-float64(r.age) / max(24., float64(len(rows))*.8))
		w[i] = age / (1 + 3.7*d*d + 1.7*d*d*d*d)
		sum += w[i]
		ss += w[i] * w[i]
		hsum += w[i] * float64(r.h)
	}
	for i := range w {
		w[i] /= sum
	}
	return w, sum * sum / ss / math.Sqrt(1+.35*hsum/sum)
}

// Start with relative absolute error, then optimize the mixture itself
// using a smoothed absolute loss. Shrink towards the prior when validation
// has little evidence, particularly for long horizons.
func fitWeights(rows []forecastSample, rw []float64, prior forecasts, evidence, scale float64) forecasts {
	var loss forecasts
	for i, r := range rows {
		for j, x := range r.p {
			d := math.Abs(x - r.y)
			if d > scale {
				d = scale + .35*math.Sqrt(scale*(d-scale))
			}
			loss[j] += rw[i] * d
		}
	}
	best := math.Inf(1)
	for j, v := range loss {
		if prior[j] > 0 {
			best = min(best, v)
		}
	}
	w := prior
	floor := .001 * scale
	power := min(11.5, 2.4+1.8*math.Log1p(evidence/4)) * min(1., evidence/7)
	for j := range w {
		w[j] *= math.Pow(min(1., (best+floor)/(loss[j]+floor)), power)
	}
	w.normalize()
	if evidence >= 5 {
		den := best + floor
		for iter := range 5 {
			var grad forecasts
			for i, r := range rows {
				p := r.p.mix(w)
				err := p - r.y
				g := rw[i] * err / math.Hypot(err, .32*den)
				for j, x := range r.p {
					grad[j] += g * max(-4., min(4., (x-p)/den))
				}
			}
			for j := range w {
				w[j] *= math.Exp(-.72 * grad[j] / math.Sqrt(float64(iter+1)))
			}
			w.normalize()
		}
	}
	// A method the held-out errors rule out must not come back through
	// the prior: shrink less the more the best one improves on it.
	var priorLoss float64
	for j, v := range loss {
		priorLoss += prior[j] * v
	}
	shrink := .16 / (1 + evidence/8) * (best + floor) / (priorLoss + floor)
	for j := range w {
		w[j] += shrink * (prior[j] - w[j])
	}
	return w
}

// Estimate how the error scale changes with the predicted level from
// held-out errors, in log space. Constant-variance series get power zero.
func errorExponent(rows []forecastSample, w forecasts, scale float64) float64 {
	if len(rows) < 30 {
		return 0
	}
	var sx, sy, xx, xy float64
	for _, r := range rows {
		p := r.p.mix(w)
		x := math.Log(max(.1, p/scale))
		y := math.Log(max(1e-6, math.Abs(r.y-p)/scale))
		sx += x
		sy += y
		xx += x * x
		xy += x * y
	}
	n := float64(len(rows))
	slope := (xy - sx*sy/n) / (xx - sx*sx/n + .022*n)
	return max(0., min(1.05, slope)) * n / (n + 45)
}

func (c *forecastCalibration) relativeScale(point, scale float64) float64 {
	if c.Exponent == 0 {
		return 1
	}
	return min(5., max(.22, math.Pow(max(.1, point/scale), c.Exponent)))
}

func (e *forecastEngine) calibrate(st *SeriesState, rows []forecastSample, anomaly bool) {
	validated := len(rows) >= 5
	prior := e.prior(st, validated)
	if !validated {
		sd := e.Noise
		if st.Points < minPoints {
			sd = max(sd, .25*st.NaiveSigma)
		}
		// Without held-out errors, take the standard error of a regression
		// on time: the noise, corrected for the terms fitted to it, and
		// the uncertainty of the level and trend, which grows with the
		// distance from the middle of the history.
		n, steps := float64(st.Points), float64(st.N)
		sd *= math.Sqrt(n / max(1, n-2-2*float64(len(e.Signal.Waves))))
		for h := 1; h == 1 || h <= 4*st.N; h = 2*h + 1 {
			d := (steps-1)/2 + float64(h)
			v := sd * math.Sqrt(1+1/n+12*d*d/(n*(steps*steps-1)))
			e.Calibration = append(e.Calibration, forecastCalibration{Horizon: h, Weights: prior, Widths: [4]float64{z95 * v, z80 * v, z80 * v, z95 * v}})
		}
		return
	}
	last := 1
	for _, r := range rows {
		last = max(last, r.h)
	}
	exponent := 0.
	for h := 1; ; h = min(2*h+1, last) {
		rw, evidence := sampleWeights(rows, h)
		w := fitWeights(rows, rw, prior, evidence, max(.025*st.Scale, 4*e.Noise))
		if h == 1 && e.Positive && e.Demand == nil {
			exponent = errorExponent(rows, w, st.Scale)
		}
		c := forecastCalibration{Horizon: h, Weights: w, Exponent: exponent}
		d := make(errorDistribution, len(rows))
		for i, r := range rows {
			p := r.p.mix(w)
			d[i] = weightedError{(r.y - p) / c.relativeScale(p, st.Scale), rw[i]}
		}
		c.fitTails(d, evidence, e.Noise, anomaly)
		e.Calibration = append(e.Calibration, c)
		if h == last {
			break
		}
	}
}

// Blend signed residual quantiles with a robust symmetric estimate.
// The latter stabilizes the tails when there are few held-out points.
// For detection, bound the influence of spikes in the calibration set.
func (c *forecastCalibration) fitTails(d errorDistribution, n, noise float64, anomaly bool) {
	d.sort()
	med := d.quantile(.5)
	quantiles := [4]float64{d.quantile(.025), d.quantile(.1), d.quantile(.9), d.quantile(.975)}
	for i := range d {
		d[i].value = math.Abs(d[i].value - med)
	}
	d.sort()
	a80, a95 := d.quantile(.8), d.quantile(.95)
	sigma := .42*d.quantile(.5)/.67449 + .38*d.quantile(.7)/1.03643 + .2*a80/z80
	conf := n / (n + 12)
	sigma = max(sigma, noise*(1-conf))
	if n < 12 {
		sigma += (12 - n) / 15 * (noise - sigma)
	}
	c.Bias = .52 * conf * max(-.3*sigma, min(.3*sigma, med))
	inner := max(1.05*sigma, .58*a80+.42*z80*sigma)
	outer := max(1.72*sigma, .49*min(a95, 3.3*sigma)+.51*z95*sigma)
	inflate := 1.025 + .12/(1+n/18)
	if anomaly {
		// A scale estimated around the median cannot be set by a few
		// held-out extremes. Keep the sign of the error for skewed data.
		inner, outer = z80*sigma, z95*sigma
		inflate = max(inflate, 1.08)
	}
	for j, width := range [4]float64{outer, inner, inner, outer} {
		asym := .67 * conf
		if j == 0 || j == 3 {
			asym = .54 * conf
		}
		side := 1.
		if j < 2 {
			side = -1
		}
		empirical := side * (quantiles[j] - med)
		if anomaly {
			empirical = min(empirical, 1.25*width)
		}
		c.Widths[j] = max(.22*sigma, width+asym*(empirical-width)+side*(med*conf-c.Bias)) * inflate
	}
	c.Widths[0] = max(c.Widths[0], c.Widths[1]+.16*sigma)
	c.Widths[3] = max(c.Widths[3], c.Widths[2]+.16*sigma)
}

func (e *forecastEngine) at(h int) forecastCalibration {
	c := e.Calibration[0]
	for _, next := range e.Calibration[1:] {
		if h <= next.Horizon {
			x := math.Log(float64(h)/float64(c.Horizon)) / math.Log(float64(next.Horizon)/float64(c.Horizon))
			for j := range c.Weights {
				c.Weights[j] += x * (next.Weights[j] - c.Weights[j])
			}
			for j := range c.Widths {
				c.Widths[j] += x * (next.Widths[j] - c.Widths[j])
			}
			c.Bias += x * (next.Bias - c.Bias)
			return c
		}
		c = next
	}
	// Beyond the last observed horizon, level and trend uncertainty
	// grows faster for local smoothing than for stable seasonal series.
	growth := math.Pow(float64(h)/float64(c.Horizon), .12+.23*(c.Weights[dampedForecast]+c.Weights[thetaForecast]))
	for j := range c.Widths {
		c.Widths[j] *= growth
	}
	return c
}

func (f *Forecaster) combine(st *SeriesState, k int, a forecasts) step {
	e := st.Engine
	c := e.at(k - st.N + 1)
	p := a.mix(c.Weights)
	scale := c.relativeScale(p, st.Scale)
	p += c.Bias * scale
	var spread float64
	for j, x := range a {
		spread += c.Weights[j] * (x - p) * (x - p)
	}
	for j := range c.Widths {
		c.Widths[j] = math.Hypot(c.Widths[j]*scale, .12*math.Sqrt(spread))
	}
	if d := e.Demand; d != nil {
		weight := min(1., 2*(1-float64(len(d.Sizes))/float64(st.Points)))
		if d.quantile(k, .5) == 0 && weight == 1 {
			p = 0
		}
		for j, q := range [4]float64{.025, .1, .9, .975} {
			v := d.quantile(k, q) - p
			if j < 2 {
				v = -v
			}
			c.Widths[j] += weight * (max(0., v) - c.Widths[j])
		}
	}
	if e.Positive {
		p = max(p, 0.)
	}
	return step{st: st, k: k, forecast: f.clamp(p), widths: c.Widths}
}
