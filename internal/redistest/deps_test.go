package redistest

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestMetricsTestutilAvailable keeps prometheus/testutil in go.mod/go.sum so
// later packages can read metric values in tests without editing go.mod.
func TestMetricsTestutilAvailable(t *testing.T) {
	reg := prometheus.NewRegistry()
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "llmgw_probe", Help: "probe"})
	reg.MustRegister(g)
	g.Set(3)
	if got := testutil.ToFloat64(g); got != 3 {
		t.Fatalf("got %v", got)
	}
}
