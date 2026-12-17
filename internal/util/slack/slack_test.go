package slack

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
)

func TestReportMsgSource(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p struct{ Text string }
		_ = json.NewDecoder(r.Body).Decode(&p)
		got = p.Text
	}))
	defer srv.Close()

	cfg := config.Env{}
	cfg.Slack.WebhookUrl = srv.URL
	for src, want := range map[string]string{"mosavi": "source: mosavi\n", " otherapp ": "source: otherapp\n"} {
		cfg.Slack.AlertSource = src
		if err := ReportMsg("switchboard-hub", "x", cfg); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(got, want) {
			t.Fatalf("AlertSource=%q: got %q, want prefix %q", src, got, want)
		}
	}
}
