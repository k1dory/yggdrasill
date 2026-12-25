package httpapi

import (
	"fmt"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// Text and label of a message go with its conversation: the chat's, or that of a sandbox deleted with
// it, at once or later.
func TestMessagesGoWithTheirConversation(t *testing.T) {
	const secret = "said-in-confidence"
	for name, erase := range map[string]func(t *testing.T, p *round2Pod, chat string){
		"the chat": func(t *testing.T, p *round2Pod, chat string) { p.api(t, "DELETE", "/chats/"+chat, nil, 204) },
		"its messages": func(t *testing.T, p *round2Pod, chat string) {
			p.api(t, "DELETE", "/chats/"+chat+"/messages", nil, 204)
		},
		"the sandbox": func(t *testing.T, p *round2Pod, _ string) { p.api(t, "DELETE", "?conversation=delete", nil, 204) },
		"the sandbox late": func(t *testing.T, p *round2Pod, _ string) {
			p.api(t, "DELETE", "", nil, 204)
			p.api(t, "DELETE", "?conversation=delete", nil, 204)
		},
	} {
		t.Run(name, func(t *testing.T) {
			onBothStores(t, "text", func(t *testing.T, p *round2Pod) {
				chat := p.chat(t, "x")
				label := map[string]string{"note": secret}
				a := p.post1(t, fields{"text": secret + " a", "chat": chat, "client": label}, "Idempotency-Key", "a")
				b := p.post1(t, fields{"text": secret + " b", "chat": chat, "client": label}, "Idempotency-Key", "b")
				p.wantCancel(t, a.MessageID, "200 cancelled") // keeps its text, for its turn
				kept := func() string {
					var out []string
					list, err := p.base.RunMessages(t.Context(), b.Run.ID)
					if err != nil {
						t.Fatal(err)
					}
					for _, m := range list {
						out = append(out, fmt.Sprintf("%s %s %v", m.ID, m.Text, m.Client))
					}
					return strings.Join(out, "\n")
				}
				if n := strings.Count(kept(), secret); n != 4 {
					t.Fatalf("%d texts and labels before, want 4:\n%s", n, kept())
				}
				p.finish(t, 204)
				if r := p.takeRun(t); r.ID != b.Run.ID {
					t.Fatalf("claimed %+v", r)
				}
				p.end(t, model.Run{ID: b.Run.ID}, "s-x")
				erase(t, p, chat)
				if left := kept(); left != "" {
					t.Fatalf("left behind: %s", left)
				}
			})
		})
	}
}
