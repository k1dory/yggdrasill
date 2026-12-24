package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// Arguments and results reach only a reader that asks (tools=full), and only as far as the profile
// keeps them; the conversation of any other client is what it was.
func TestToolCallsInTheConversation(t *testing.T) {
	lines := []string{
		`{"type":"acp.tool_call","tool_call_id":"t1","title":"Run","status":"pending"}`,
		`{"type":"acp.tool_update","tool_call_id":"t1","status":"completed","input":{"command":"ls"},"output":"a.txt"}`,
		`{"type":"acp.message","text":"done"}`,
	}
	for keep, want := range map[string]string{"full": `"output":"a.txt"`, "input": `"input":{"command":"ls"}`, "off": `"status":"completed"`} {
		t.Run(keep, func(t *testing.T) {
			p := newRound2Pod(t)
			sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			sb.Launch = &model.Launch{HarnessToolIO: keep}
			if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
			p.claim(t)
			if code, body := p.post(t, "b1", strings.Join(lines, "\n")); code != 200 {
				t.Fatalf("output: %d %s", code, body)
			}
			roles := func(msgs []model.Message) (out []string) {
				for _, m := range msgs[1:] { // after the task
					out = append(out, m.Role)
				}
				return out
			}
			plain := p.messages(t)
			if got := strings.Join(roles(plain), " "); got != "tool assistant" || plain[1].Text != "Run" || len(plain[1].Data) != 0 {
				t.Fatalf("without tools=full: %s %+v", got, plain[1])
			}
			var full []model.Message
			if err := json.Unmarshal(p.api(t, "GET", "/messages?tools=full", nil, 200), &full); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(roles(full), " "); got != "tool tool_update assistant" {
				t.Fatalf("tools=full: %s", got)
			}
			data := string(full[2].Data)
			if !strings.Contains(data, want) || keep != "full" && strings.Contains(data, "a.txt") || keep == "off" && strings.Contains(data, "command") {
				t.Fatalf("tool_io %s shows %s", keep, data)
			}
			p.api(t, "GET", "/messages?tools=some", nil, 400)

			req, _ := http.NewRequestWithContext(t.Context(), "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages/stream?tools=full", nil)
			req.Header.Set("Authorization", "Bearer t0k")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer time.AfterFunc(5*time.Second, func() { resp.Body.Close() }).Stop()
			seen, buf := "", make([]byte, 4096)
			for !strings.Contains(seen, "event: assistant") {
				n, err := resp.Body.Read(buf)
				seen += string(buf[:n])
				if err != nil {
					break
				}
			}
			resp.Body.Close()
			if !strings.Contains(seen, "event: tool_update") || !strings.Contains(seen, want) {
				t.Fatalf("stream: %s", seen)
			}
		})
	}
}
