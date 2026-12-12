package pgwire

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestResultCacheQuotedFunctions(t *testing.T) {
	t.Parallel()
	metrics := NewMetrics(prometheus.NewRegistry())
	r := newViewCatalog(t).replica(t, func(o *Options) {
		o.ResultCacheSize = 64 << 20
		o.Metrics = metrics
	})
	conn := r.admin(t, pgx.QueryExecModeSimpleProtocol)
	mustExec(t, conn, "CREATE SCHEMA IF NOT EXISTS lake.public")
	mustExec(t, conn, "CREATE TABLE lake.public.draws AS SELECT 1 AS i")
	hits := metrics.resultCache.WithLabelValues("hit")
	for _, tc := range []struct {
		expr    string
		wantHit bool
	}{
		{`max("random"())`, false},
		{`max(system.main."RaNdOm" /* draw */ ())`, false},
		{`max("system"."main".random())`, false},
		{`max(i) AS "random", '"random"()' /* "random"() */`, true},
	} {
		query := "SELECT " + tc.expr + " FROM lake.public.draws"
		texts(t, conn, query)
		before := testutil.ToFloat64(hits)
		texts(t, conn, query)
		if hit := testutil.ToFloat64(hits) > before; hit != tc.wantHit {
			t.Errorf("%s: cache hit = %v, want %v", query, hit, tc.wantHit)
		}
	}
}

func TestResultCacheQuotedMacroDependencies(t *testing.T) {
	sets := functionSetsOf([]string{
		"random\tVOLATILE\ttrue\tscalar\t",
		"draw value\t\tfalse\tmacro\t" + `main."RaNdOm"()`,
		"wrapper\t\tfalse\tmacro\t" + `"draw value"()`,
		"escaped\t\tfalse\tmacro\t" + `U&"\0072andom"()`,
		"constant\t\tfalse\tmacro\t" + `'"random"()'`,
	})
	for name, want := range map[string]bool{"draw value": true, "wrapper": true, "escaped": true, "constant": false} {
		if sets.unstable[name] != want {
			t.Errorf("%s unstable = %v, want %v", name, !want, want)
		}
	}
}
