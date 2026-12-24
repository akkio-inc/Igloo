package models

import (
	"bytes"
	"encoding/gob"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"testing"
)

// Each panel has a weekly cycle, a second cycle, a trend and a known
// promotion. Vary both the noise law and the noise level across series.
func forecastPanel(seed uint64, anomaly bool) (train, future []seriesRow, spikes []bool) {
	r := rand.New(rand.NewPCG(seed, 42))
	for j := range 4 {
		n := 196 + 28*j
		phase := 2 * math.Pi * r.Float64()
		for d := range n + 28 {
			x := float64(d)
			promo := float64(r.IntN(2))
			week := math.Sin(2*math.Pi*x/7 + phase)
			y := 60 + .12*x + 14*week + 8*math.Cos(2*math.Pi*x/30) + 15*promo
			noise := r.NormFloat64()
			switch j {
			case 1:
				noise = r.ExpFloat64() - 1
			case 2:
				noise *= math.Sqrt(2 / (r.ExpFloat64() + r.ExpFloat64() + r.ExpFloat64()))
			case 3:
				noise *= y / 85
			}
			y += (1 + float64(j)) * noise
			spike := (d-n)%14 == 6
			if anomaly && (spike || d == 45 || d == n-20) {
				y += math.Copysign(8*(1+float64(j)), week)
			}
			row := seriesRow{day: d, series: strconv.Itoa(j), y: y, promo: promo}
			if d < n {
				row.noY = d%43 == 9
				train = append(train, row)
			} else {
				future = append(future, row)
				spikes = append(spikes, spike)
			}
		}
	}
	return
}

func fitPanel(t testing.TB, seed uint64, anomaly bool) (*Forecaster, ForecastQuery, []seriesRow, []bool) {
	t.Helper()
	train, future, spikes := forecastPanel(seed, anomaly)
	f, err := TrainForecaster(seriesTable(train, true, true), "day", "spend", "campaign", "", ForecastConfig{Anomaly: anomaly, Seed: seed})
	if err != nil {
		t.Fatal(err)
	}
	q := ForecastQuery{Input: seriesTable(future, true, true), TimeCol: "day", SeriesCol: "campaign", TargetCol: "spend", Interval: .99}
	return f, q, future, spikes
}

func TestForecastPanelAccuracy(t *testing.T) {
	var errSum, winkler, total float64
	var inside80, inside95 [4]float64
	for seed := uint64(1); seed <= 6; seed++ {
		f, q, truth, _ := fitPanel(t, seed, false)
		predict := func(interval float64) [][]any {
			q.Interval = interval
			res, err := f.Forecast(q)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Rows) != len(truth) {
				t.Fatalf("got %d predictions, want %d", len(res.Rows), len(truth))
			}
			return res.Rows
		}
		a, b := predict(.8), predict(.95)
		for i, v := range truth {
			p := a[i][2].(float64)
			l, u := a[i][3].(float64), a[i][4].(float64)
			lo, hi := b[i][3].(float64), b[i][4].(float64)
			if a[i][0] != v.series || b[i][0] != v.series {
				t.Fatalf("wrong series %v", a[i])
			}
			if !(lo <= l && l <= p && p <= u && u <= hi && p == b[i][2].(float64)) {
				t.Fatalf("intervals %v and %v", a[i], b[i])
			}
			if l <= v.y && v.y <= u {
				inside80[i/28]++
			}
			if lo <= v.y && v.y <= hi {
				inside95[i/28]++
			}
			winkler += hi - lo + 40*max(0., lo-v.y, v.y-hi)
			errSum += 2 * math.Abs(p-v.y) / (math.Abs(p) + math.Abs(v.y))
			total++
		}
	}
	var covered80, covered95 float64
	for j := range inside80 {
		covered80 += inside80[j]
		covered95 += inside95[j]
		// A good aggregate can hide undercoverage of the noisiest series.
		if math.Abs(4*inside80[j]/total-.8) > .07 || math.Abs(4*inside95[j]/total-.95) > .06 {
			t.Errorf("noise group %d covered %.0f / %.0f of %.0f", j, inside80[j], inside95[j], total/4)
		}
	}
	smape, c80, c95 := errSum/total, covered80/total, covered95/total
	t.Logf("%.0f points, symmetric error %.4f%%, coverage %.4f%% / %.4f%%, 95%% Winkler %.4f", total, 100*smape, 100*c80, 100*c95, winkler/total)
	// Measured on the identical panels with the v1.0.0-rc.21 tree
	// model. Guard sharpness as well as coverage against wider intervals.
	if smape >= .062080 || winkler/total >= 39.4566 || math.Abs(c80-.8) >= .037798 || math.Abs(c95-.95) >= .009821 {
		t.Error("expected lower point and interval errors than the tree model")
	}
}

func TestAnomalyPanelAccuracy(t *testing.T) {
	var tp, fp, fn, normal int
	for seed := uint64(1); seed <= 6; seed++ {
		f, q, _, spikes := fitPanel(t, seed, true)
		res, err := f.Detect(q)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) != len(spikes) {
			t.Fatalf("got %d rows", len(res.Rows))
		}
		for i, row := range res.Rows {
			flag := row[6].(bool)
			if spikes[i] {
				if flag {
					tp++
				} else {
					fn++
				}
			} else {
				normal++
				if flag {
					fp++
				}
			}
		}
	}
	f1 := float64(2*tp) / float64(2*tp+fp+fn)
	t.Logf("F1 %.4f, found %d/%d spikes, %d/%d false positives", f1, tp, tp+fn, fp, normal)
	// The release model found 26 of 48 spikes with 11 false alarms.
	if f1 <= .6118 || fp >= 11 {
		t.Error("expected higher F1 and fewer false alarms than the tree model")
	}
}

func BenchmarkForecastPanel(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		f, q, _, _ := fitPanel(b, 1, false)
		if _, err := f.Forecast(q); err != nil {
			b.Fatal(err)
		}
	}
}

// Exercise the catalog and blob paths used by a saved SQL model.
func reloadForecast(t *testing.T, class string, f *Forecaster) *Forecaster {
	t.Helper()
	a := &Artifact{Class: class, Forecaster: f}
	blob, sha, err := a.Encode()
	if err != nil {
		t.Fatal(err)
	}
	store, blobs := NewMemoryStore(), NewMemory()
	ctx := t.Context()
	if err := blobs.Put(ctx, sha, blob); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, Model{Schema: "public", Name: "daily", Class: class, Blob: sha, BlobSize: int64(len(blob))}, false); err != nil {
		t.Fatal(err)
	}
	row, err := store.Get(ctx, "public", "daily")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := blobs.Get(ctx, row.Blob)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := DecodeArtifact(raw, row.Blob)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Class != class || loaded.Forecaster == nil {
		t.Fatalf("decoded class %q", loaded.Class)
	}
	return loaded.Forecaster
}

func TestForecastArtifactPanel(t *testing.T) {
	var train, future []seriesRow
	for j, n := range []int{5, 12, 224} {
		for k := 0; k < n+7; k++ {
			if k == 21 {
				continue
			} // absent timestamp
			promo := float64(k % 3)
			y := 30 + .2*float64(k) + 6*promo + 4*math.Sin(2*math.Pi*float64(k)/7)
			if k%5 < 2 {
				y += 20
			}
			if k == 41 {
				promo = math.NaN()
			}
			if k == 68 || k == n+2 {
				y += 90
			}
			r := seriesRow{day: k, series: strconv.Itoa(j), y: y, promo: promo, noY: k == 25 || k == 26}
			if k < n {
				train = append(train, r)
			} else {
				future = append(future, r)
			}
		}
	}
	table := func(rows []seriesRow) *Table {
		tbl := seriesTable(rows, true, true)
		c := &TableCol{Name: "channel", Type: TypeString, TypeName: "VARCHAR"}
		for _, r := range rows {
			v := "retail"
			if r.day%5 < 2 {
				v = "online"
			}
			c.Str, c.Null = append(c.Str, v), append(c.Null, r.day == 17)
		}
		tbl.Cols = append(tbl.Cols, c)
		return tbl
	}
	q := ForecastQuery{Input: table(future), TimeCol: "day", TargetCol: "spend", SeriesCol: "campaign", Interval: .95}
	for _, class := range []string{ClassForecast, ClassAnomaly} {
		t.Run(class, func(t *testing.T) {
			f, err := TrainForecaster(table(train), "day", "spend", "campaign", "", ForecastConfig{Anomaly: class == ClassAnomaly, Evaluate: true, TestSize: 14})
			if err != nil {
				t.Fatal(err)
			}
			if len(f.Series) != 3 || !slices.Contains(f.Lags, 14) || !slices.Contains(f.Windows, 7) {
				t.Fatalf("lags %v, windows %v", f.Lags, f.Windows)
			}
			if len(f.Series[2].Engine.Signal.Drivers) < 2 {
				t.Fatal("missing numeric or categorical effect")
			}
			if class == ClassAnomaly && f.Series[2].Points >= 221 {
				t.Error("training spike was not scrubbed")
			}
			loaded := reloadForecast(t, class, f)
			var buf bytes.Buffer
			if err := gob.NewEncoder(&buf).Encode(f); err != nil {
				t.Fatal(err)
			}
			var binary Forecaster
			if err := gob.NewDecoder(&buf).Decode(&binary); err != nil {
				t.Fatal(err)
			}
			binary.prepare()
			for _, method := range []func(*Forecaster, ForecastQuery) (*Result, error){(*Forecaster).Forecast, (*Forecaster).Detect, (*Forecaster).EvaluateOn} {
				want, err := method(f, q)
				if err != nil || len(want.Rows) != 21 {
					t.Fatalf("before save %v, %v", want, err)
				}
				for _, model := range []*Forecaster{loaded, &binary} {
					got, err := method(model, q)
					if err != nil || !reflect.DeepEqual(got, want) {
						t.Fatalf("result changed after loading %v, %v", got, err)
					}
				}
			}
		})
	}
}

func TestForecastFoldIsolation(t *testing.T) {
	// Deliberately change the level before the training window and
	// inside the gap. End the window with missing observations so a
	// full-history interpolator would also read the first test target.
	r := rand.New(rand.NewPCG(70, 9))
	var rows []seriesRow
	for k := range 130 {
		v := seasonal(k, r, 80, 2)
		if k < 25 || k >= 105 && k < 110 {
			v += 1e5
		}
		if k == 71 || k == 118 {
			v += 60
		}
		promo := float64(k % 5)
		rows = append(rows, seriesRow{day: k, y: v + promo, promo: promo, noY: k == 103 || k == 104})
	}
	for _, anomaly := range []bool{false, true} {
		cfg := ForecastConfig{Anomaly: anomaly, Evaluate: true, MaxTrainSize: 80, TestSize: 20, Gap: 5, PredictionInterval: .8}
		f, err := TrainForecaster(seriesTable(rows, false, true), "day", "spend", "", "", cfg)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := TrainForecaster(seriesTable(rows[25:105], false, true), "day", "spend", "", "", ForecastConfig{Anomaly: anomaly})
		if err != nil {
			t.Fatal(err)
		}
		got, err := f.Method(ClassForecast, "SHOW_EVALUATION_METRICS")
		if err != nil {
			t.Fatal(err)
		}
		// The recursive path still has known promotions through the gap.
		future := slices.Clone(rows[105:])
		for i := range cfg.Gap {
			future[i].noY = true
		}
		want, err := ref.EvaluateOn(ForecastQuery{Input: seriesTable(future, false, true), TimeCol: "day", TargetCol: "spend", Interval: .8})
		if err != nil {
			t.Fatal(err)
		}
		for i, row := range want.Rows {
			a, b := got.Rows[i][2].(float64), row[2].(float64)
			if math.Abs(a-b) > 1e-7*max(1., math.Abs(b)) {
				t.Errorf("anomaly %v, %s got %g, separate training window %g", anomaly, row[1], a, b)
			}
		}
	}
}

func TestForecastShortAndPartial(t *testing.T) {
	for n := 4; n <= 12; n++ {
		var rows []seriesRow
		for k := range n {
			rows = append(rows, seriesRow{day: k, y: 10 + 2*float64(k)})
		}
		if n >= 6 {
			rows[n-1].y = 1
		}
		f, err := TrainForecaster(seriesTable(rows, false, false), "day", "spend", "", "", ForecastConfig{Method: "best"})
		if err != nil {
			t.Fatal(err)
		}
		res, err := f.Forecast(ForecastQuery{Periods: 3, Interval: .95})
		if err != nil {
			t.Fatal(err)
		}
		for h, row := range res.Rows {
			want := 10 + 2*float64(n+h)
			if p := row[2].(float64); math.Abs(p-want) > 2 || !(row[3].(float64) <= p && p <= row[4].(float64)) {
				t.Errorf("%d training rows, step %d forecast %v, want near %v", n, h+1, row, want)
			}
		}
	}
}

func TestForecastIntermittentDemand(t *testing.T) {
	var rows []seriesRow
	for k := range 210 {
		var v float64
		if k%7 == 2 {
			v = 20 + float64(k%3)
		}
		rows = append(rows, seriesRow{day: k, y: v})
	}
	f, err := TrainForecaster(seriesTable(rows, false, false), "day", "spend", "", "", ForecastConfig{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := reloadForecast(t, ClassForecast, f).Forecast(ForecastQuery{Periods: 14, Interval: .95})
	if err != nil {
		t.Fatal(err)
	}
	for k, row := range res.Rows {
		p, lo, hi := row[2].(float64), row[3].(float64), row[4].(float64)
		if !(lo >= 0 && lo <= p && p <= hi) || k%7 != 2 && p != 0 || k%7 == 2 && p < 15 {
			t.Errorf("step %d, forecast %v", k, row)
		}
	}
}

func TestTimeGridDailyAndWeeklyCycles(t *testing.T) {
	var rows []seriesRow
	value := func(k int) float64 {
		return 55 + 10*math.Sin(2*math.Pi*float64(k)/24) + 8*math.Cos(2*math.Pi*float64(k)/168)
	}
	const n = 7 * 168
	for k := range n {
		rows = append(rows, seriesRow{day: k, y: value(k)})
	}
	tbl := seriesTable(rows, false, false)
	start := day0.UnixMicro()
	for i := range rows {
		tbl.Cols[0].Micros[i] = start + int64(i)*microsPerHour
	}
	f, err := TrainForecaster(tbl, "day", "spend", "", "", ForecastConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(f.Lags, 168) {
		t.Fatalf("missing weekly lag %v", f.Lags)
	}
	// The training history shouldn't count against the query's sparsity limit.
	future := seriesTable([]seriesRow{{}}, false, false)
	future.Cols[0].Micros[0] = start + (n+11)*microsPerHour
	res, err := f.Forecast(ForecastQuery{Input: future, TimeCol: "day", Interval: .95})
	if err != nil {
		t.Fatal(err)
	}
	if p := res.Rows[0][2].(float64); math.Abs(p-value(n+11)) > 1 {
		t.Errorf("got %v, want near %v", p, value(n+11))
	}
}
func TestForecastShortNoisyPaths(t *testing.T) {
	r := rand.New(rand.NewPCG(45, 9))
	for _, n := range []int{4, 8, 12, 15, 20, 28, 40, 60} {
		var rows []seriesRow
		for k := range n {
			rows = append(rows, seriesRow{day: k, y: 100 + r.NormFloat64()})
		}
		f, err := TrainForecaster(seriesTable(rows, false, false), "day", "spend", "", "", ForecastConfig{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := f.Forecast(ForecastQuery{Periods: 90, Interval: .95})
		if err != nil {
			t.Fatal(err)
		}
		for i, row := range res.Rows {
			p, lo, hi := row[2].(float64), row[3].(float64), row[4].(float64)
			if !(lo <= p && p <= hi && hi-lo < 100 && math.Abs(p-100) < 50) {
				t.Errorf("n=%d step %d: unstable forecast %v", n, i+1, row)
				break
			}
		}
	}
}

func TestAnomalyConstantSeries(t *testing.T) {
	for _, v := range []float64{0, 22.5, -12.75} {
		var rows []seriesRow
		for k := range 100 {
			rows = append(rows, seriesRow{day: k, y: v})
		}
		f, err := TrainForecaster(seriesTable(rows[:91], false, false), "day", "spend", "", "", ForecastConfig{Evaluate: true, Anomaly: true})
		if err != nil {
			t.Fatal(err)
		}
		rows[95].y += 12
		res, err := reloadForecast(t, ClassAnomaly, f).Detect(ForecastQuery{TimeCol: "day", TargetCol: "spend", Input: seriesTable(rows[91:], false, false), Interval: .99})
		if err != nil {
			t.Fatal(err)
		}
		for i, row := range res.Rows {
			if row[6] != (i == 4) || row[3] != v {
				t.Errorf("constant series at %v, got %v", v, row)
				break
			}
		}
	}
}

// The points of a series that goes on along its trend are not anomalies,
// however short the history, and a point well off the trend is.
func TestAnomalyShortTrend(t *testing.T) {
	for _, noise := range []float64{0, .2, 1} {
		var flagged, normal, found, spikes int
		for n := 8; n <= 60; n += 4 {
			for seed := range uint64(6) {
				r := rand.New(rand.NewPCG(seed, uint64(n)))
				var rows []seriesRow
				for k := range n + 14 {
					rows = append(rows, seriesRow{day: k, y: 10 + 2*float64(k) + noise*r.NormFloat64()})
				}
				rows[n+7].y += 30
				f, err := TrainForecaster(seriesTable(rows[:n], false, false), "day", "spend", "", "", ForecastConfig{Anomaly: true})
				if err != nil {
					t.Fatal(err)
				}
				res, err := reloadForecast(t, ClassAnomaly, f).Detect(ForecastQuery{TimeCol: "day", TargetCol: "spend", Input: seriesTable(rows[n:], false, false), Interval: .99})
				if err != nil {
					t.Fatal(err)
				}
				for i, row := range res.Rows {
					switch flag := row[6].(bool); {
					case i == 7:
						spikes++
						found += btoi(flag)
					default:
						normal++
						flagged += btoi(flag)
					}
				}
			}
		}
		t.Logf("noise %v: %d/%d points on the trend flagged, %d/%d spikes found", noise, flagged, normal, found, spikes)
		if limit := normal * 8 / 100; noise == 0 && flagged > 0 || flagged > limit {
			t.Errorf("noise %v: %d of %d points on the trend are anomalies", noise, flagged, normal)
		}
		if found < spikes*95/100 {
			t.Errorf("noise %v: found %d of %d spikes", noise, found, spikes)
		}
	}
}

// The regression that stands in for the trees on short series forecasts
// from its own forecasts, and must not run away.
func TestForecastShortSeriesStaysInRange(t *testing.T) {
	for _, n := range []int{12, 16, 24} {
		for seed := range uint64(200) {
			r := rand.New(rand.NewPCG(seed, uint64(n)))
			var rows []seriesRow
			lo, hi, walk := math.Inf(1), math.Inf(-1), 0.
			for k := range n {
				walk += r.NormFloat64()
				y := 200 + 2*walk
				lo, hi = min(lo, y), max(hi, y)
				rows = append(rows, seriesRow{day: k, y: y})
			}
			f, err := TrainForecaster(seriesTable(rows, false, false), "day", "spend", "", "", ForecastConfig{})
			if err != nil {
				t.Fatal(err)
			}
			res, err := reloadForecast(t, ClassForecast, f).Forecast(ForecastQuery{Periods: 14, Interval: .95})
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range res.Rows {
				if p := row[2].(float64); p < lo-4*(hi-lo) || p > hi+4*(hi-lo) {
					t.Fatalf("%d steps between %v and %v, seed %d: forecast %v", n, lo, hi, seed, p)
				}
			}
		}
	}
}

// Before per-series calibration was added, the shared model stored
// only normalized spreads in horizon buckets.
func TestForecastLegacyArtifact(t *testing.T) {
	r := rand.New(rand.NewPCG(2, 8))
	var rows []seriesRow
	for k := range 84 {
		rows = append(rows, seriesRow{day: k, y: seasonal(k, r, 40, 1)})
	}
	f, err := TrainForecaster(seriesTable(rows, false, false), "day", "spend", "", "", ForecastConfig{})
	if err != nil {
		t.Fatal(err)
	}
	st := f.Series[0]
	st.Engine = nil
	f.Sigma = []float64{1 / st.Scale, 2 / st.Scale}
	got, err := reloadForecast(t, ClassForecast, f).Forecast(ForecastQuery{Periods: 4, Interval: .95})
	if err != nil {
		t.Fatal(err)
	}
	for i, sd := range []float64{1, 2, 2, 2 * math.Sqrt2} {
		row := got.Rows[i]
		p := row[2].(float64)
		if math.Abs(row[4].(float64)-p-z95*sd) > 1e-10 || math.Abs(p-row[3].(float64)-z95*sd) > 1e-10 {
			t.Errorf("step %d, old interval changed %v", i+1, row)
		}
	}
}

// A day of minutes is 1440 steps, not the 288 of a day of five minutes: each
// finer grid's forecast of the next day comes as near as the noise lets it.
func TestForecastFineGridDailyCycle(t *testing.T) {
	const minute = microsPerHour / 60
	for _, step := range []int64{minute / 2, minute, 2 * minute, 5 * minute, 15 * minute} {
		day := int(microsPerDay / step)
		r := rand.New(rand.NewPCG(1, 2))
		value := make([]float64, 6*day)
		rows := make([]seriesRow, 5*day)
		for i := range value {
			value[i] = 100 + 30*math.Sin(2*math.Pi*float64(i)/float64(day)) + 2*r.NormFloat64()
			if i < len(rows) {
				rows[i].y = value[i]
			}
		}
		tbl := seriesTable(rows, false, false)
		for i := range rows {
			tbl.Cols[0].Micros[i] = day0.UnixMicro() + int64(i)*step
		}
		f, err := TrainForecaster(tbl, "day", "spend", "", "", ForecastConfig{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := f.Forecast(ForecastQuery{Periods: day, Interval: .95})
		if err != nil {
			t.Fatal(err)
		}
		var miss, covered float64
		for i, row := range res.Rows {
			y := value[len(rows)+i]
			miss += math.Abs(row[2].(float64)-y) / float64(day)
			if y >= row[3].(float64) && y <= row[4].(float64) {
				covered += 1 / float64(day)
			}
		}
		// The noise alone misses by 1.6; five-minute lags missed minutes by 17.
		if miss > 2 || covered < .9 {
			t.Errorf("steps of %d s: mean absolute error %.2f, %.0f%% within the 95%% interval", step/1e6, miss, 100*covered)
		}
	}
}
