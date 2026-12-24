package httpapi

import (
	"encoding/json"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// PUT /files/content hands the mode to the pod and says what the file has; the answer of a runner
// that does not know it has none.
func TestTheModeOfAWrittenFile(t *testing.T) {
	p := newRound2Pod(t)
	url := p.s.platform.URL + "/v1/sandboxes/" + p.sb.ID + "/files/content?path=run.sh"
	for _, bad := range []string{"4755", "rwx", "99", "0o755"} {
		if resp, raw := call(t, "PUT", url+"&mode="+bad, "t0k", "x", nil); resp.StatusCode != 400 {
			t.Errorf("mode %s: %d %s", bad, resp.StatusCode, raw)
		}
	}
	var after int64
	for _, tc := range []struct{ query, asked, said, want string }{
		{"&mode=0755", "0755", "0755", `"mode":"0755"`},
		{"", "0644", "0600", `"mode":"0600"`},
		{"&mode=0755", "0755", "", ""},
	} {
		done := make(chan string, 1)
		go func() {
			resp, raw := call(t, "PUT", url+tc.query, "t0k", "x", nil)
			if resp.StatusCode != 200 {
				t.Errorf("%s: %d %s", tc.query, resp.StatusCode, raw)
			}
			done <- string(raw)
		}()
		var evs []model.Event
		for len(evs) == 0 {
			_, raw := call(t, "GET", p.s.gateway.URL+"/agent/fs/requests?wait=1s&after="+jsonInt(after), "", nil, p.cert)
			if err := json.Unmarshal(raw, &evs); err != nil {
				t.Fatal(err)
			}
		}
		after = evs[0].ID
		var req model.FSRequest
		_ = json.Unmarshal([]byte(evs[0].Data), &req)
		if req.Mode != tc.asked {
			t.Errorf("%q: the pod is asked for mode %q", tc.query, req.Mode)
		}
		call(t, "POST", p.s.gateway.URL+"/agent/fs/results", "", model.FSResult{Request: req.ID, OK: true, Size: 1, Mode: tc.said}, p.cert)
		if raw := <-done; !strings.Contains(raw, tc.want) || tc.want == "" && strings.Contains(raw, "mode") {
			t.Errorf("answer %s, want %s", raw, tc.want)
		}
	}
}
