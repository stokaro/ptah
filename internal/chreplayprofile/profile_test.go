package chreplayprofile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chreplayprofile"
)

func TestWithSelectionRefusesUnsupportedInputs_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		setting string
		want    string
	}{
		{"another dialect", "postgres://localhost/shadow", "http_send_timeout", `.*requires a ClickHouse shadow database`},
		{"a result filter", "clickhouse://localhost/shadow", "additional_result_filter", `.*cannot retain "additional_result_filter"`},
		{"an overflow mode", "clickhouse://localhost/shadow", "read_overflow_mode", `.*cannot retain "read_overflow_mode"`},
		{"an analyzer alias in the URL", "clickhouse://localhost/shadow?enable_analyzer=0", "allow_experimental_analyzer", `.*remove it from the shadow URL`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := chreplayprofile.WithSelection(t.Context(), test.url, []string{test.setting}, nil)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
