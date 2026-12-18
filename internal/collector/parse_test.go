package collector

import (
	"errors"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		want    Sample
		wantErr error
	}{
		{"no labels", "vllm:num_requests_waiting 3\nvllm:kv_cache_usage_perc 0.4\n", Sample{3, 0.4}, nil},
		{"labels: waiting sums, kv maxes", `# HELP x y
# TYPE vllm:num_requests_waiting gauge
vllm:num_requests_waiting{engine="0",model_name="m"} 2.0
vllm:num_requests_waiting{engine="1",model_name="m"} 5.0
vllm:kv_cache_usage_perc{engine="0",model_name="m"} 0.2
vllm:kv_cache_usage_perc{engine="1",model_name="m"} 0.7
`, Sample{7, 0.7}, nil},
		{"by_reason and created are not waiting", `vllm:num_requests_waiting_by_reason{reason="capacity"} 9
vllm:num_requests_waiting_created 1.7e9
vllm:num_requests_waiting 1
vllm:kv_cache_usage_perc 0.1
`, Sample{1, 0.1}, nil},
		{"prefix-only names ignored", "vllm:num_requests_waitingx 9\nxvllm:num_requests_waiting 9\nvllm:num_requests_waiting 2\nvllm:kv_cache_usage_perc 0\nvllm:kv_cache_usage_perc_extra 1\n", Sample{2, 0}, nil},
		{"timestamp token", "vllm:num_requests_waiting 4 1700000000000\nvllm:kv_cache_usage_perc{a=\"}\"} 0.5 1700000000000\n", Sample{4, 0.5}, nil},
		{"nan inf negative dropped", "vllm:num_requests_waiting NaN\nvllm:num_requests_waiting +Inf\nvllm:num_requests_waiting -1\nvllm:num_requests_waiting 2\nvllm:kv_cache_usage_perc 0.3\nvllm:kv_cache_usage_perc NaN\n", Sample{2, 0.3}, nil},
		{"all waiting samples invalid", "vllm:num_requests_waiting NaN\nvllm:kv_cache_usage_perc 0.3\n", Sample{}, ErrMissing},
		{"kv clamped", "vllm:num_requests_waiting 0\nvllm:kv_cache_usage_perc 1.7\n", Sample{0, 1}, nil},
		{"kv missing", "vllm:num_requests_waiting 1\n", Sample{}, ErrMissing},
		{"waiting missing", "vllm:kv_cache_usage_perc 0.1\n", Sample{}, ErrMissing},
		{"empty", "", Sample{}, ErrMissing},
		{"garbage value", "vllm:num_requests_waiting abc\nvllm:kv_cache_usage_perc 0.1\n", Sample{}, ErrMissing},
		{"too large", strings.Repeat("# x\n", maxBodyBytes/4+1), Sample{}, ErrTooLarge},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse(strings.NewReader(tc.body))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestParseErrorHasNoBody(t *testing.T) {
	_, err := Parse(strings.NewReader(`vllm:num_requests_waiting{model_name="SECRET-MODEL-1"} abc`))
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("err = %v", err)
	}
}
