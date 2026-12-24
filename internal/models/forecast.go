package models

import (
	"context"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/akkio-inc/igloo/internal/ml"
)

// FORECAST and ANOMALY_DETECTION share a model of the panel's detrended
// targets. Each series also has its own statistical forecasts. Predictions
// of held-out steps set their weights and the prediction intervals.
//
// minPoints is the minimum number of observations for a series to enter
// the shared model. Below minTreeRows it is a linear regression.
const (
	minPoints   = 12
	minTreeRows = 60
)

// endogenous names the features made of the target, which explanations
// report together, as Snowflake does.
const endogenous = "aggregated_endogenous_features"

// ForecastConfig is CONFIG_OBJECT of FORECAST and ANOMALY_DETECTION.
type ForecastConfig struct {
	Anomaly   bool
	Frequency string
	Evaluate  bool
	// NSplits, MaxTrainSize, TestSize and Gap are evaluation_config's, as
	// scikit-learn's TimeSeriesSplit takes them; PredictionInterval is
	// the interval its metrics use.
	NSplits, MaxTrainSize, TestSize, Gap int
	PredictionInterval                   float64
	LowerBound, UpperBound               *float64
	AggNumeric, AggCategorical           string
	AggTarget                            string
	AggColumn                            map[string]string
	SkipErrors                           bool
	Seed                                 uint64
	// Interrupt, if set, stops training when it returns an error.
	Interrupt func() error
	// Method is CONFIG_OBJECT's method: 'fast' or 'best', or a foundation
	// model's name, which Foundation resolves (see foundation.go), with
	// ContextWindow of each series' last steps, and Context the
	// statement's.
	Method        string
	ContextWindow int
	Foundation    Foundation
	Context       context.Context
}

// Forecaster is a trained FORECAST or ANOMALY_DETECTION model.
type Forecaster struct {
	TimeCol   string    `json:"time_col"`
	TargetCol string    `json:"target_col"`
	SeriesCol string    `json:"series_col,omitempty"`
	Freq      Frequency `json:"frequency"`
	Lags      []int     `json:"lags"`
	Windows   []int     `json:"windows,omitempty"`
	Calendar  []string  `json:"calendar,omitempty"`
	Exog      []Feature `json:"exog,omitempty"`
	ExogAgg   []string  `json:"exog_agg,omitempty"`
	AggTarget string    `json:"agg_target"`
	// Series are each series' state at the end of training.
	Series []*SeriesState `json:"series"`
	Model  *ml.GBM        `json:"model,omitempty"`
	Linear *ml.Linear     `json:"linear,omitempty"`
	// Sigma is the cross-validated error's spread, in a series' scale,
	// for forecasts 1, 2-3, 4-7, ... steps ahead.
	Sigma      []float64       `json:"sigma"`
	Lower      *float64        `json:"lower,omitempty"`
	Upper      *float64        `json:"upper,omitempty"`
	Metrics    []SeriesMetrics `json:"metrics,omitempty"`
	Importance []SeriesWeights `json:"importance,omitempty"`
	Logs       []SeriesLog     `json:"logs,omitempty"`
	// MetricsInterval is the prediction interval the metrics used.
	MetricsInterval float64 `json:"metrics_interval,omitempty"`
	// Foundation, if set, says a foundation model forecasts the series
	// (see foundation.go).
	Foundation *FoundationState `json:"foundation,omitempty"`

	interrupt func() error
}

// SeriesState is what forecasting a series needs.
type SeriesState struct {
	// Key is the series' value as text; "" for a model of one series.
	Key   string  `json:"key"`
	Scale float64 `json:"scale"`
	// A and B are the trend taken out: A + B*step, in the scaled target.
	A float64 `json:"a"`
	B float64 `json:"b"`
	// Start is the timestamp of step 0, N the steps of training.
	Start int64 `json:"start"`
	N     int   `json:"n"`
	// Only a validation window can start partway along the original grid.
	calendarOffset int
	// History holds the last steps' detrended, scaled values, the last
	// one step N-1's.
	History []float64 `json:"history"`
	// Low and High are the range of the detrended, scaled values. Older
	// artifacts have neither.
	Low  float64 `json:"low,omitempty"`
	High float64 `json:"high,omitempty"`
	// Naive series forecast their Last value, with NaiveSigma's spread.
	Naive      bool    `json:"naive,omitempty"`
	Last       float64 `json:"last"`
	NaiveSigma float64 `json:"naive_sigma,omitempty"`
	Points     int     `json:"points"`
	// Older artifacts have only the shared model and its pooled Sigma.
	Engine *forecastEngine `json:"engine,omitempty"`
}

// SeriesMetrics are a series' cross-validated errors.
type SeriesMetrics struct {
	Key    string             `json:"key"`
	Values map[string]float64 `json:"values"`
	StdDev map[string]float64 `json:"stddev,omitempty"`
}

// SeriesWeights are a series' feature importances.
type SeriesWeights struct {
	Key      string    `json:"key"`
	Features []string  `json:"features"`
	Types    []string  `json:"types"`
	Scores   []float64 `json:"scores"`
}

// SeriesLog is what training had to say of a series.
type SeriesLog struct {
	Key     string   `json:"key"`
	Message []string `json:"messages"`
}

func (f *Forecaster) single() bool { return f.SeriesCol == "" }

func (f *Forecaster) prepare() {
	if f.Model != nil {
		f.Model.Prepare()
	}
}

func (f *Forecaster) maxLag() int {
	m := 0
	for _, l := range f.Lags {
		m = max(m, l)
	}
	for _, w := range f.Windows {
		m = max(m, w)
	}
	return m
}

// series is a series' data on its grid of steps.
type series struct {
	key   string
	start int64
	// y holds the target of each step, NaN where there is none; known says
	// which steps train the model (not a labeled or found anomaly).
	y     []float64
	known []bool
	// exog holds each exogenous column's value at each step: numbers in
	// num, categories in cat (ok false where missing).
	num   [][]float64
	cat   [][]string
	catOK [][]bool
	st    *SeriesState
	// r is the scaled, detrended target, with missing steps filled in.
	r []float64
	// rowAt says which steps the input had a row at.
	rowAt []bool
}

// seriesKey is a row's series as text.
func seriesKey(c *TableCol, i int) (string, bool) {
	if c == nil {
		return "", true
	}
	if c.Null[i] {
		return "", false
	}
	if c.Type == TypeNumber || c.Type == TypeTime {
		return labelText(c, i), true
	}
	return c.Str[i], true
}

// grid lays rows of t out on series' grids of steps: aggregated per step.
type gridInput struct {
	t                          *Table
	ts, target, seriesC, label *TableCol
	exog                       []*TableCol
	history                    int // steps already trained, excluded from the query sparsity check
}

func newGridInput(t *Table, timeCol, targetCol, seriesCol, labelCol string, exogNames []string) (*gridInput, error) {
	g := &gridInput{t: t}
	if g.ts = t.Col(timeCol); g.ts == nil {
		return nil, inputErr("TIMESTAMP_COLNAME %s is not a column of the input", timeCol)
	}
	if g.ts.Type != TypeTime {
		return nil, inputErr("the timestamp %s is of type %s; it must be a timestamp or date", g.ts.Name, g.ts.TypeName)
	}
	if targetCol != "" {
		if g.target = t.Col(targetCol); g.target == nil {
			return nil, inputErr("TARGET_COLNAME %s is not a column of the input", targetCol)
		}
		if g.target.Type != TypeNumber {
			return nil, inputErr("the target %s is of type %s; it must be a number", g.target.Name, g.target.TypeName)
		}
	}
	if seriesCol != "" {
		if g.seriesC = t.Col(seriesCol); g.seriesC == nil {
			return nil, inputErr("SERIES_COLNAME %s is not a column of the input", seriesCol)
		}
	}
	if labelCol != "" {
		if g.label = t.Col(labelCol); g.label == nil {
			return nil, inputErr("LABEL_COLNAME %s is not a column of the input", labelCol)
		}
		if g.label.Type != TypeBool {
			return nil, inputErr("the label %s is of type %s; it must be a boolean", g.label.Name, g.label.TypeName)
		}
	}
	for _, name := range exogNames {
		c := t.Col(name)
		if c == nil {
			return nil, inputErr("the model was trained with the column %s, which the input lacks", name)
		}
		if c.Type == TypeOther {
			return nil, inputErr("column %s is of type %s; exogenous columns are numbers, strings, booleans or timestamps", c.Name, c.TypeName)
		}
		g.exog = append(g.exog, c)
	}
	return g, nil
}

// byseries groups row numbers by series, each group's in time order, and
// returns the keys in order.
func (g *gridInput) bySeries() ([]string, map[string][]int, int) {
	groups := map[string][]int{}
	skipped := 0
	for i := range g.t.N {
		if g.ts.Null[i] {
			skipped++
			continue
		}
		k, ok := seriesKey(g.seriesC, i)
		if !ok {
			skipped++
			continue
		}
		groups[k] = append(groups[k], i)
	}
	keys := make([]string, 0, len(groups))
	for k, rows := range groups {
		keys = append(keys, k)
		sort.SliceStable(rows, func(a, b int) bool { return g.ts.Micros[rows[a]] < g.ts.Micros[rows[b]] })
	}
	slices.Sort(keys)
	return keys, groups, skipped
}

func exogNumeric(c *TableCol) bool { return c.Type == TypeNumber || c.Type == TypeTime }

func exogNum(c *TableCol, i int) float64 {
	if c.Null[i] {
		return math.NaN()
	}
	if c.Type == TypeTime {
		return float64(c.Micros[i]) / 1e6
	}
	return c.Num[i]
}

// layout aggregates a series' rows onto its grid from start: steps up to
// the last row's.
func (g *gridInput) layout(key string, rows []int, freq Frequency, start int64, aggTarget string, exogAgg []string) (*series, error) {
	s := &series{key: key, start: start}
	if len(rows) == 0 {
		return s, nil
	}
	n := freq.index(start, g.ts.Micros[rows[len(rows)-1]]) + 1
	if n > g.history+20*len(rows)+1000 {
		return nil, inputErr("the timestamps of series %s are too sparse for a step of %s; set the frequency in CONFIG_OBJECT", key, freq.Name)
	}
	if n <= 0 {
		return nil, inputErr("series %s has timestamps before its start", key)
	}
	byStep := map[int][]int{}
	for _, i := range rows {
		k := freq.index(start, g.ts.Micros[i])
		if k < 0 {
			return nil, inputErr("series %s has timestamps before %s", key, time.UnixMicro(start).UTC().Format(time.DateTime))
		}
		byStep[k] = append(byStep[k], i)
	}
	s.y, s.known, s.rowAt = make([]float64, n), make([]bool, n), make([]bool, n)
	for k := range byStep {
		s.rowAt[k] = true
	}
	s.num, s.cat, s.catOK = make([][]float64, len(g.exog)), make([][]string, len(g.exog)), make([][]bool, len(g.exog))
	for j, c := range g.exog {
		if exogNumeric(c) {
			s.num[j] = make([]float64, n)
		} else {
			s.cat[j], s.catOK[j] = make([]string, n), make([]bool, n)
		}
	}
	for k := g.history; k < n; k++ {
		rs := byStep[k]
		s.y[k] = math.NaN()
		if g.target != nil {
			var vals []float64
			for _, i := range rs {
				if g.target.Null[i] || g.label != nil && !g.label.Null[i] && g.label.Str[i] == "true" {
					continue // a known anomaly does not train
				}
				vals = append(vals, g.target.Num[i])
			}
			s.y[k] = aggregate(aggTarget, vals)
			s.known[k] = !math.IsNaN(s.y[k])
		}
		for j, c := range g.exog {
			if s.num[j] != nil {
				vals := make([]float64, 0, len(rs))
				for _, i := range rs {
					vals = append(vals, exogNum(c, i))
				}
				s.num[j][k] = aggregate(exogAgg[j], vals)
				continue
			}
			var vals []string
			for _, i := range rs {
				if !c.Null[i] {
					vals = append(vals, c.Str[i])
				}
			}
			s.cat[j][k], s.catOK[j][k] = aggregateText(exogAgg[j], vals)
		}
	}
	return s, nil
}

// TrainForecaster trains a FORECAST or ANOMALY_DETECTION model.
func TrainForecaster(t *Table, timeCol, targetCol, seriesCol, labelCol string, cfg ForecastConfig) (*Forecaster, error) {
	if model, ok, err := foundationFor(cfg); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return trainFoundation(t, timeCol, targetCol, seriesCol, labelCol, cfg, model)
	}
	f := &Forecaster{AggTarget: strings.ToUpper(cfg.AggTarget), interrupt: cfg.Interrupt}
	if f.AggTarget == "" {
		f.AggTarget = strings.ToUpper(cfg.AggNumeric)
	}
	if f.AggTarget == "" {
		f.AggTarget = "MEAN"
	}
	if err := checkAggregation("aggregation_target", f.AggTarget, false); err != nil {
		return nil, err
	}
	var exogNames []string
	for _, c := range t.Cols {
		if !slices.ContainsFunc([]string{timeCol, targetCol, seriesCol, labelCol}, func(n string) bool { return n != "" && strings.EqualFold(n, c.Name) }) {
			exogNames = append(exogNames, c.Name)
		}
	}
	g, err := newGridInput(t, timeCol, targetCol, seriesCol, labelCol, exogNames)
	if err != nil {
		return nil, err
	}
	if g.target == nil {
		return nil, inputErr("TARGET_COLNAME is required")
	}
	f.TimeCol, f.TargetCol = g.ts.Name, g.target.Name
	if g.seriesC != nil {
		f.SeriesCol = g.seriesC.Name
	}
	for _, c := range g.exog {
		how := strings.ToUpper(cfg.AggNumeric)
		kind := TypeNumber.String()
		if !exogNumeric(c) {
			how, kind = strings.ToUpper(cfg.AggCategorical), TypeString.String()
		}
		if v, ok := cfg.AggColumn[strings.ToLower(c.Name)]; ok {
			how = strings.ToUpper(v)
		}
		if how == "" {
			how = "MEAN"
			if !exogNumeric(c) {
				how = "MODE"
			}
		}
		if err := checkAggregation("the aggregation of "+c.Name, how, !exogNumeric(c)); err != nil {
			return nil, err
		}
		f.Exog = append(f.Exog, Feature{Name: c.Name, Type: kind})
		f.ExogAgg = append(f.ExogAgg, how)
	}
	keys, groups, skipped := g.bySeries()
	if len(keys) == 0 {
		return nil, inputErr("the input has no rows with a timestamp")
	}
	if skipped > 0 {
		f.Logs = append(f.Logs, SeriesLog{Message: []string{strconv.Itoa(skipped) + " rows with a NULL timestamp or series were left out"}})
	}
	if cfg.Frequency != "" {
		if f.Freq, err = ParseFrequency(cfg.Frequency); err != nil {
			return nil, err
		}
	} else {
		var stamps [][]int64
		for _, k := range keys {
			var ts []int64
			for _, i := range groups[k] {
				if len(ts) == 0 || ts[len(ts)-1] != g.ts.Micros[i] {
					ts = append(ts, g.ts.Micros[i])
				}
			}
			stamps = append(stamps, ts)
		}
		if f.Freq, err = inferFrequency(stamps); err != nil {
			return nil, err
		}
	}
	f.Lower, f.Upper = cfg.LowerBound, cfg.UpperBound
	var all []*series
	for _, k := range keys {
		rows := groups[k]
		s, err := g.layout(k, rows, f.Freq, g.ts.Micros[rows[0]], f.AggTarget, f.ExogAgg)
		if err != nil {
			return nil, err
		}
		points := 0
		for _, ok := range s.known {
			if ok {
				points++
			}
		}
		if points < 2 {
			err := errSeries(k, inputErr("at least two unique timestamps are required"))
			if cfg.SkipErrors && !f.single() {
				f.Logs = append(f.Logs, SeriesLog{Key: k, Message: []string{err.Error()}})
				continue
			}
			return nil, err
		}
		s.st = &SeriesState{Key: k, Start: s.start, N: len(s.y), Points: points}
		if f.single() {
			s.st.Key = ""
		}
		all = append(all, s)
	}
	if len(all) == 0 {
		return nil, inputErr("no series has two points to train on")
	}
	if err := f.crossValidate(all, cfg); err != nil {
		return nil, err
	}
	if err := f.trainPanel(all, cfg); err != nil {
		return nil, err
	}
	for _, s := range all {
		if s.st.Naive && s.st.Points < minPoints {
			f.Logs = append(f.Logs, SeriesLog{Key: s.st.Key, Message: []string{"fewer than 12 points: a naive forecast, its last value"}})
		}
		f.Series = append(f.Series, s.st)
	}
	f.importance(all)
	return f, nil
}

// chooseFeatures picks lags, rolling windows and calendar features for the
// series' frequency and lengths.
func (f *Forecaster) chooseFeatures(all []*series) {
	// Missing lags have their own tree bin. A short series need not
	// restrict which seasons the rest of the panel can learn.
	limit := 1
	for _, s := range all {
		if !s.st.Naive && s.st.Points >= minPoints {
			limit = max(limit, len(s.y)/3)
		}
	}
	add := func(l int) {
		if l >= 1 && l <= limit && !slices.Contains(f.Lags, l) {
			f.Lags = append(f.Lags, l)
		}
	}
	for _, l := range []int{1, 2, 3} {
		add(l)
	}
	if m := f.Freq.season(); m > 3 {
		add(m - 1)
		add(m)
		add(m + 1)
		add(2 * m)
	}
	add(f.Freq.secondSeason())
	slices.Sort(f.Lags)
	// A window's mean is summed at every step: a day of minutes takes part of one.
	for _, w := range []int{3, min(f.Freq.season(), maxWindow)} {
		if w >= 2 && w <= limit && !slices.Contains(f.Windows, w) {
			f.Windows = append(f.Windows, w)
		}
	}
	f.Calendar = f.Freq.calendarFeatures()
}

// maxWindow is the most steps a feature takes the mean of.
const maxWindow = 288

// normalize scales a series, takes out its trend if it has one, and
// fills in the steps it lacks.
func (f *Forecaster) normalize(s *series) {
	st := s.st
	var obs []float64
	var ks []float64
	for k, ok := range s.known {
		if ok {
			obs = append(obs, s.y[k])
			ks = append(ks, float64(k))
		}
	}
	st.Points = len(obs)
	if len(obs) == 0 {
		st.Scale = 1
		st.Naive = true
		s.r = make([]float64, len(s.y))
		return
	}
	st.Last = obs[len(obs)-1]
	var absSum float64
	for _, v := range obs {
		absSum += math.Abs(v)
	}
	st.Scale = absSum / float64(len(obs))
	if st.Scale < 1e-12 {
		st.Scale = 1
	}
	// An exactly constant series must keep its exact value. Floating
	// point rounding in a weighted mean can otherwise flag it as anomalous.
	st.Naive = len(obs) < minPoints || !slices.ContainsFunc(obs, func(v float64) bool { return v != st.Last })
	if st.Naive {
		var diffs []float64
		for i := 1; i < len(obs); i++ {
			diffs = append(diffs, obs[i]-obs[i-1])
		}
		st.NaiveSigma = robustSigma(diffs)
	}
	// The trend: least squares of the scaled target on the step, kept when
	// it moves the level over the series by more than half the spread
	// around it.
	z := make([]float64, len(obs))
	for i, v := range obs {
		z[i] = v / st.Scale
	}
	mk, mz := mean(ks), mean(z)
	var sxy, sxx float64
	for i := range z {
		sxy += (ks[i] - mk) * (z[i] - mz)
		sxx += (ks[i] - mk) * (ks[i] - mk)
	}
	st.A, st.B = mz, 0
	if sxx > 0 && len(z) >= minPoints {
		b := sxy / sxx
		var res []float64
		for i := range z {
			res = append(res, z[i]-(mz+b*(ks[i]-mk)))
		}
		var sq float64
		for _, r := range res {
			sq += r * r
		}
		spread := math.Sqrt(sq / float64(len(res)))
		if math.Abs(b)*float64(len(s.y)) > 0.5*spread {
			st.A, st.B = mz-b*mk, b
		}
	}
	// Detrended values, steps without a target filled in from their
	// neighbors.
	n := len(s.y)
	s.r = make([]float64, n)
	last := -1
	for k := range n {
		if !s.known[k] {
			continue
		}
		s.r[k] = s.y[k]/st.Scale - (st.A + st.B*float64(k))
		if last >= 0 && k-last > 1 {
			for m := last + 1; m < k; m++ {
				w := float64(m-last) / float64(k-last)
				s.r[m] = s.r[last]*(1-w) + s.r[k]*w
			}
		}
		if last < 0 {
			for m := 0; m < k; m++ {
				s.r[m] = s.r[k]
			}
		}
		last = k
	}
	for m := last + 1; m < n; m++ {
		s.r[m] = s.r[last]
	}
	st.Low, st.High = slices.Min(s.r), slices.Max(s.r)
}

// featureNames are the model's features, in order.
func (f *Forecaster) featureNames() ([]string, []ml.Kind) {
	var names []string
	var kinds []ml.Kind
	for _, l := range f.Lags {
		names, kinds = append(names, "lag_"+strconv.Itoa(l)), append(kinds, ml.Numeric)
	}
	for _, w := range f.Windows {
		names, kinds = append(names, "rolling_mean_"+strconv.Itoa(w)), append(kinds, ml.Numeric)
	}
	for _, c := range f.Calendar {
		names, kinds = append(names, c), append(kinds, ml.Numeric)
	}
	for _, e := range f.Exog {
		k := ml.Numeric
		if e.Type != TypeNumber.String() {
			k = ml.Categorical
		}
		names, kinds = append(names, e.Name), append(kinds, k)
	}
	if !f.single() {
		names, kinds = append(names, "__series"), append(kinds, ml.Categorical)
	}
	return names, kinds
}

// exogAt gives a step's exogenous values.
type exogAt func(j, k int) (float64, string, bool)

// fill writes step k's features; rAt gives the detrended target at a step
// (NaN before the first).
func (f *Forecaster) fill(r *ml.RowValues, st *SeriesState, k int, rAt func(int) float64, exog exogAt) {
	j := 0
	for _, l := range f.Lags {
		r.Num[j] = rAt(k - l)
		j++
	}
	for _, w := range f.Windows {
		var sum float64
		n := 0
		for i := k - w; i < k; i++ {
			if v := rAt(i); !math.IsNaN(v) {
				sum += v
				n++
			}
		}
		r.Num[j] = math.NaN()
		if n > 0 {
			r.Num[j] = sum / float64(n)
		}
		j++
	}
	ts := f.Freq.at(st.Start, st.calendarOffset+k)
	for _, c := range f.Calendar {
		r.Num[j] = calendarValue(c, ts)
		j++
	}
	for e := range f.Exog {
		num, cat, ok := exog(e, k)
		r.Num[j], r.Str[j], r.Missing[j] = num, cat, !ok
		j++
	}
	if !f.single() {
		r.Str[j], r.Missing[j] = st.Key, false
	}
}

func seriesExog(s *series) exogAt {
	return func(j, k int) (float64, string, bool) {
		if k >= len(s.y) {
			return math.NaN(), "", false
		}
		if s.num[j] != nil {
			return s.num[j][k], "", true
		}
		return math.NaN(), s.cat[j][k], s.catOK[j][k]
	}
}

func rFrom(r []float64) func(int) float64 {
	return func(i int) float64 {
		if i < 0 || i >= len(r) {
			return math.NaN()
		}
		return r[i]
	}
}

// trainingFrame builds rows with a known target, optionally limited to
// the last tail steps of each series for feature importance.
func (f *Forecaster) trainingFrame(all []*series, tail int) (*ml.Frame, []float64) {
	names, kinds := f.featureNames()
	builders := make([]*ml.Builder, len(names))
	for j := range names {
		builders[j] = ml.NewBuilder(names[j], kinds[j])
	}
	var y []float64
	var r ml.RowValues
	r.Size(len(names))
	for _, s := range all {
		if s.st.Naive || s.st.Points < minPoints {
			continue
		}
		rAt := rFrom(s.r)
		ex := seriesExog(s)
		start := 1
		if tail > 0 {
			start = max(start, len(s.y)-tail)
		}
		for k := start; k < len(s.y); k++ {
			if !s.known[k] {
				continue
			}
			f.fill(&r, s.st, k, rAt, ex)
			for j, b := range builders {
				if kinds[j] == ml.Numeric {
					b.AddNum(r.Num[j])
				} else if !r.Missing[j] {
					b.AddString(r.Str[j])
				} else {
					b.AddMissing()
				}
			}
			y = append(y, s.r[k])
		}
	}
	fr := &ml.Frame{N: len(y)}
	for _, b := range builders {
		fr.Cols = append(fr.Cols, b.Column())
	}
	return fr, y
}

// fitSignal jointly estimates trend, Fourier terms and known covariates.
// The design uses column numbers so user column names can't shadow a wave.
// Only coefficients and missing-value means are needed at prediction time.
func fitSignal(s *series, periods []int) (forecastSignal, error) {
	var signal forecastSignal
	var steps []int
	var y []float64
	for k := range s.y {
		if s.known[k] {
			steps = append(steps, k)
			y = append(y, s.y[k]/s.st.Scale)
		}
	}
	fr := &ml.Frame{N: len(y)}
	numeric := func(fn func(int) float64) {
		col := make([]float64, len(y))
		for i, k := range steps {
			col[i] = fn(k)
		}
		fr.Cols = append(fr.Cols, ml.NumericColumn(strconv.Itoa(len(fr.Cols)), col))
	}
	numeric(func(k int) float64 { return float64(k - s.st.N + 1) })
	for _, p := range periods {
		// Keep degrees of freedom for noise, even on a partial cycle.
		if p < 2 || len(y) < max(8, p) {
			continue
		}
		for order := 1; order <= min(5, p/2, len(y)/6); order++ {
			rate := 2 * math.Pi * float64(order) / float64(p)
			if slices.ContainsFunc(signal.Waves, func(w forecastWave) bool { return math.Abs(w.Rate-rate) < 1e-9 }) {
				continue
			}
			signal.Waves = append(signal.Waves, forecastWave{Rate: rate})
			numeric(func(k int) float64 { return math.Cos(rate * float64(k)) })
			numeric(func(k int) float64 {
				if order*2 == p {
					return 0
				}
				return math.Sin(rate * float64(k))
			})
		}
	}
	start := len(fr.Cols)
	drivers := s.signalDrivers(steps)
	for _, j := range drivers {
		if s.num[j] != nil {
			numeric(func(k int) float64 { return s.num[j][k] })
		} else {
			b := ml.NewBuilder(strconv.Itoa(len(fr.Cols)), ml.Categorical)
			for _, k := range steps {
				if s.catOK[j][k] {
					b.AddString(s.cat[j][k])
				} else {
					b.AddMissing()
				}
			}
			fr.Cols = append(fr.Cols, b.Column())
		}
	}
	fit, err := ml.FitLinearLevels(fr, y, false, 0, 8)
	if err != nil {
		return signal, err
	}
	signal.Level = fit.Intercept * s.st.Scale
	for i, t := range fit.Terms {
		j, _ := strconv.Atoi(t.Feature)
		v := fit.Coef[i] * s.st.Scale
		switch {
		case j == 0:
			signal.Slope = v
		case j < start:
			w := &signal.Waves[(j-1)/2]
			if (j-1)%2 == 0 {
				w.Cos = v
			} else {
				w.Sin = v
			}
		default:
			signal.Drivers = append(signal.Drivers, forecastDriver{Column: drivers[j-start], Mean: t.Mean, Weight: v, Category: t.Cat, Level: t.Level})
		}
	}
	return signal, nil
}

// fit trains one small residual model for the panel. Fixed rounds avoid
// a second, nested holdout for early stopping at every rolling origin.
func (f *Forecaster) fit(all []*series, cfg ForecastConfig) error {
	fr, y := f.trainingFrame(all, 0)
	if fr.N == 0 {
		return nil
	}
	var err error
	if fr.N < minTreeRows {
		f.Linear, err = ml.FitLinear(fr, y, false, 0)
		return err
	}
	p := ml.Params{Objective: ml.Regression, Rounds: 32, NumLeaves: 8, LearningRate: .13,
		MinDataInLeaf: min(14, max(2, fr.N/12)), Seed: cfg.Seed, Interrupt: f.interrupt}
	f.Model, _, err = ml.TrainGBM(fr, y, nil, nil, p)
	return err
}

// path forecasts residuals recursively. The feature row and scoring
// buffers belong to the query and are reused at each step.
func (f *Forecaster) path(st *SeriesState, last int, ex exogAt) []float64 {
	names, _ := f.featureNames()
	var r ml.RowValues
	r.Size(len(names))
	var bins []uint8
	var pos []int
	var out []float64
	if f.Model != nil {
		bins = make([]uint8, len(names))
		out = make([]float64, 1)
	} else {
		pos = f.Linear.Positions(names)
		out = make([]float64, len(pos)+1)
	}
	base := st.N - len(st.History)
	known := make([]float64, last-base+1)
	copy(known, st.History)
	rAt := func(i int) float64 {
		if i < base {
			return math.NaN()
		}
		return known[i-base]
	}
	for k := st.N; k <= last; k++ {
		f.fill(&r, st, k, rAt, ex)
		var v float64
		if f.Model != nil {
			f.Model.BinRow(&r, bins)
			f.Model.RawRow(bins, out)
			v = out[0]
		} else {
			v = f.Linear.RowContributions(&r, pos, out)
			// Fitted to few rows, the regression can amplify its own
			// forecasts at every step, without end. Hold it to the values
			// the series has had, as a tree's leaves are.
			if st.Low < st.High {
				v = max(st.Low, min(st.High, v))
			}
		}
		known[k-base] = finiteOr(v, 0)
	}
	return known[len(st.History):]
}

// level turns a detrended forecast of step k into the target's units,
// within the bounds.
func (f *Forecaster) level(st *SeriesState, k int, r float64) float64 {
	return f.clamp(st.Scale * (st.A + st.B*float64(k) + r))
}

// horizonBucket groups forecasts by how far ahead: 1, 2-3, 4-7, ...
func horizonBucket(h int) int { return bits(h) }

func bits(h int) int {
	b := 0
	for h > 1 {
		h >>= 1
		b++
	}
	return b
}

// sigma is the spread of a forecast h steps ahead, in a series' scale.
func (f *Forecaster) sigma(h int) float64 {
	return sigmaAt(f.Sigma, h)
}

func sigmaAt(sigma []float64, h int) float64 {
	if len(sigma) == 0 {
		return 0
	}
	b := horizonBucket(h)
	if b < len(sigma) {
		return sigma[b]
	}
	last := len(sigma) - 1
	return sigma[last] * math.Sqrt(float64(h)/float64(int(1)<<last))
}

// window gives the fold its own mask, time origin and fitted state.
// The calendar alone keeps the original anchor (e.g. January 31 even
// when a capped training window starts at the end of February).
func (s *series) window(from, end int) *series {
	w := *s
	w.y, w.known, w.r = s.y[from:end], slices.Clone(s.known[from:end]), nil
	w.st = &SeriesState{Key: s.st.Key, Start: s.start, N: end - from, calendarOffset: s.st.calendarOffset + from}
	if from > 0 {
		w.num, w.cat, w.catOK = slices.Clone(s.num), slices.Clone(s.cat), slices.Clone(s.catOK)
		for j := range w.num {
			if s.num[j] != nil {
				w.num[j] = s.num[j][from:]
			} else {
				w.cat[j], w.catOK[j] = s.cat[j][from:], s.catOK[j][from:]
			}
		}
	}
	return &w
}

// panelModel shares only the input schema and bounds with a new fold.
func (f *Forecaster) panelModel() *Forecaster {
	return &Forecaster{Freq: f.Freq, SeriesCol: f.SeriesCol, Exog: f.Exog, Lower: f.Lower, Upper: f.Upper, interrupt: f.interrupt}
}

// crossValidate evaluates exactly the requested splits. Even the interval
// calibration and anomaly mask are fitted inside each training window.
func (f *Forecaster) crossValidate(all []*series, cfg ForecastConfig) error {
	interval := cfg.PredictionInterval
	if interval <= 0 || interval >= 1 {
		interval = .95
	}
	f.MetricsInterval = interval
	if !cfg.Evaluate {
		return nil
	}
	splits := max(cfg.NSplits, 1)
	runs := make(map[string][]*cvRun)
	for i := range splits {
		var train, source []*series
		var ends []int
		for _, s := range all {
			n, test := len(s.y), cfg.TestSize
			if test <= 0 {
				test = n / (splits + 1)
			}
			cut := n - (splits-i)*test
			end := cut - cfg.Gap
			if test <= 0 || end < 2 || end > n {
				continue
			}
			from := 0
			if cfg.MaxTrainSize > 0 {
				from = max(0, end-cfg.MaxTrainSize)
			}
			if from > 0 {
				s = s.window(from, n)
				cut, end = cut-from, end-from
			}
			w := s.window(0, end)
			if first := slices.Index(w.known, true); first < 0 || !slices.Contains(w.known[first+1:], true) {
				continue
			}
			train, source, ends = append(train, w), append(source, s), append(ends, cut+test)
		}
		if len(train) == 0 {
			continue
		}
		fold := f.panelModel()
		if err := fold.trainPanel(train, cfg); err != nil {
			return err
		}
		for j, w := range train {
			s := source[j]
			var want []int
			for k := w.st.N + cfg.Gap; k < ends[j]; k++ {
				if s.known[k] {
					want = append(want, k)
				}
			}
			if len(want) == 0 {
				continue
			}
			r := &cvRun{prev: w.st.Last}
			for _, p := range fold.forecastSteps(w.st, want, seriesExog(s)) {
				r.add(fold, p, s.y[p.k], interval)
			}
			runs[s.st.Key] = append(runs[s.st.Key], r)
		}
	}
	for _, s := range all {
		if rs := runs[s.st.Key]; len(rs) > 0 {
			f.Metrics = append(f.Metrics, seriesMetrics(s.st.Key, rs, interval))
		}
	}
	return nil
}

// cvRun keeps the actual bounds issued for the split, in target units.
type cvRun struct {
	ys, fs, lo, hi []float64
	prev           float64
}

func (r *cvRun) add(f *Forecaster, p step, y, interval float64) {
	lo, hi := p.bounds(interval)
	r.ys, r.fs = append(r.ys, y), append(r.fs, p.forecast)
	r.lo, r.hi = append(r.lo, f.clamp(lo)), append(r.hi, f.clamp(hi))
}

// metricNames are the metrics SHOW_EVALUATION_METRICS lists, in order;
// the interval metrics' names carry their interval.
func metricNames(interval float64) []string {
	return []string{"MAE", "MAPE", "MDA", "MSE", "SMAPE",
		"WINKLER_ALPHA=" + strconv.FormatFloat(round6(1-interval), 'f', -1, 64),
		"COVERAGE_INTERVAL=" + strconv.FormatFloat(interval, 'f', -1, 64)}
}

func round6(v float64) float64 { return math.Round(v*1e6) / 1e6 }

func runMetrics(r *cvRun, interval float64) []float64 {
	return []float64{ml.MAE(r.ys, r.fs), ml.MAPE(r.ys, r.fs), ml.MDA(r.prev, r.ys, r.fs), ml.MSE(r.ys, r.fs), ml.SMAPE(r.ys, r.fs),
		ml.Winkler(r.ys, r.lo, r.hi, 1-interval), ml.Coverage(r.ys, r.lo, r.hi)}
}

// seriesMetrics averages a series' runs, with their standard deviation
// over the runs when there are several.
func seriesMetrics(key string, runs []*cvRun, interval float64) SeriesMetrics {
	names := metricNames(interval)
	m := SeriesMetrics{Key: key, Values: map[string]float64{}, StdDev: map[string]float64{}}
	vals := make([][]float64, len(names))
	for _, r := range runs {
		for i, v := range runMetrics(r, interval) {
			if !math.IsNaN(v) {
				vals[i] = append(vals[i], v)
			}
		}
	}
	for i, name := range names {
		if len(vals[i]) == 0 {
			continue
		}
		m.Values[name] = mean(vals[i])
		if len(vals[i]) > 1 {
			mu := mean(vals[i])
			var sq float64
			for _, v := range vals[i] {
				sq += (v - mu) * (v - mu)
			}
			m.StdDev[name] = math.Sqrt(sq / float64(len(vals[i])-1))
		}
	}
	return m
}

// finish keeps what forecasting a series needs: its last steps.
func (f *Forecaster) finish(s *series) {
	keep := min(len(s.r), f.maxLag()+1)
	s.st.History = slices.Clone(s.r[len(s.r)-keep:])
}

// importance is each series' features' shares of its mean absolute SHAP
// values, the target's own features together.
func (f *Forecaster) importance(all []*series) {
	if f.Model == nil && f.Linear == nil {
		return
	}
	names, _ := f.featureNames()
	group := func(j int) (string, string) {
		switch {
		case j < len(f.Lags)+len(f.Windows):
			return endogenous, "derived_from_endogenous"
		case j < len(f.Lags)+len(f.Windows)+len(f.Calendar):
			return names[j], "derived_from_timestamp"
		case j < len(names)-btoi(!f.single()):
			return names[j], "user_provided"
		}
		return "", ""
	}
	for _, s := range all {
		if s.st.Naive || s.st.Points < minPoints {
			continue
		}
		fr, _ := f.trainingFrame([]*series{s}, 200)
		if fr.N == 0 {
			continue
		}
		var phi []float64
		if f.Model != nil {
			v, err := f.Model.MeanAbsContributions(fr, 200)
			if err != nil {
				continue
			}
			phi = v
		} else {
			c := f.Linear.Contributions(fr)
			T := len(f.Linear.Terms)
			phi = make([]float64, len(names))
			for i := range fr.N {
				for k, term := range f.Linear.Terms {
					j := slices.Index(names, term.Feature)
					if j >= 0 {
						phi[j] += math.Abs(c[i*(T+1)+k]) / float64(fr.N)
					}
				}
			}
		}
		scores := map[string]float64{}
		types := map[string]string{}
		var order []string
		var total float64
		for j := range names {
			name, typ := group(j)
			if name == "" {
				continue
			}
			if _, ok := scores[name]; !ok {
				order = append(order, name)
			}
			scores[name] += phi[j]
			types[name] = typ
			total += phi[j]
		}
		w := SeriesWeights{Key: s.st.Key}
		for _, name := range order {
			v := scores[name]
			if total > 0 {
				v /= total
			}
			w.Features, w.Types, w.Scores = append(w.Features, name), append(w.Types, types[name]), append(w.Scores, v)
		}
		f.Importance = append(f.Importance, w)
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// seriesByKey finds a series' state.
func (f *Forecaster) seriesByKey(key string) *SeriesState {
	for _, s := range f.Series {
		if s.Key == key {
			return s
		}
	}
	return nil
}
