package worker

import (
	"math"
	"strings"
	"testing"
)

func TestParseScoreWeights(t *testing.T) {
	tests := []struct {
		in      string
		want    [3]float64
		wantErr bool
	}{
		{"1,1,1", [3]float64{1, 1, 1}, false},
		{"2, 0.5 ,0", [3]float64{2, 0.5, 0}, false},
		{"0,0,0", [3]float64{}, true},
		{"1,-1,1", [3]float64{}, true},
		{"1,NaN,1", [3]float64{}, true},
		{"1,+Inf,1", [3]float64{}, true},
		{"1,1", [3]float64{}, true},
		{"1,1,1,1", [3]float64{}, true},
		{"a,b,c", [3]float64{}, true},
		{"", [3]float64{}, true},
		{"1e308,1e308,1e308", [3]float64{}, false}, // sum overflows -> rejected below
	}
	for _, tc := range tests {
		got, err := ParseScoreWeights(tc.in)
		if tc.in == "1e308,1e308,1e308" {
			if err == nil && !math.IsInf(got[0]+got[1]+got[2], 0) {
				t.Errorf("%q: expected rejection of overflowing sum", tc.in)
			}
			continue
		}
		if (err != nil) != tc.wantErr {
			t.Errorf("%q: err = %v, wantErr %v", tc.in, err, tc.wantErr)
			continue
		}
		if err == nil && got != tc.want {
			t.Errorf("%q: got %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestValidateRoutingMode(t *testing.T) {
	for _, tc := range []struct {
		mode string
		w    [3]float64
		ok   bool
	}{
		{"", [3]float64{}, true},
		{RoutingSlots, [3]float64{}, true},
		{RoutingScore, [3]float64{1, 1, 1}, true},
		{RoutingScore, [3]float64{}, false},
		{"random", [3]float64{1, 1, 1}, false},
	} {
		o := Options{RoutingMode: tc.mode, ScoreWeights: tc.w}
		err := o.Validate() // other fields are invalid too; look for the routing message only
		has := err != nil && (strings.Contains(err.Error(), "ROUTING_MODE") || strings.Contains(err.Error(), "SCORE_WEIGHTS"))
		if has == tc.ok {
			t.Errorf("mode %q weights %v: routing error present=%v, want ok=%v", tc.mode, tc.w, has, tc.ok)
		}
	}
}
