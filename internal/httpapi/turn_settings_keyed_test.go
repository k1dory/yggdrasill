package httpapi

import (
	"encoding/json"
	"testing"

	"agent-sandbox/internal/model"
)

// The answer to a message with settings is lost after its delivery, as a new run or into one that waits:
// the retry gets that run, and other settings under the key are another request.
func TestAKeyedMessageWithSettingsIsDeliveredOnce(t *testing.T) {
	for _, mode := range []string{deliverNew, deliverAppend} {
		t.Run(mode, func(t *testing.T) {
			dsn := reviewPostgresURL(t)
			st := openReviewPostgres(t, dsn)
			s, id := deliveryStack(t, st, mode), deliverySandbox(t, st, deliverNew)
			sb, err := st.GetSandbox(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			sb.Launch = &model.Launch{HarnessInput: "text", HarnessCommand: `claude -p "$SANDBOX_TASK"`}
			if err := st.UpdateSandbox(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
			say := func(key, text, instructions string) (code int, m MessageResponse) {
				t.Helper()
				resp, out := call(t, "POST", s.platform.URL+"/v1/sandboxes/"+id+"/messages", "alice-tok",
					fields{"text": text, "instructions": instructions}, map[string]string{"Idempotency-Key": key})
				_ = json.Unmarshal(out, &m)
				return resp.StatusCode, m
			}
			if mode == deliverAppend {
				if code, _ := say("first", "wait", "Be brief."); code != 202 {
					t.Fatal(code)
				}
			}
			deliverySQL(t, dsn, `CREATE FUNCTION test_dies() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture: the attempt died'; END $$;
				CREATE TRIGGER test_dies BEFORE UPDATE ON idempotency FOR EACH ROW WHEN (NEW.status <> OLD.status) EXECUTE FUNCTION test_dies()`)
			_, first := say("k", deliveredText, "Be brief.") // its answer is not stored: the client never got it
			deliverySQL(t, dsn, `DROP TRIGGER test_dies ON idempotency; UPDATE idempotency SET created_at = created_at - interval '3 minutes'`)
			if code, _ := say("k", deliveredText, "Be long."); code != 422 {
				t.Fatalf("other settings under the key: %d", code)
			}
			code, again := say("k", deliveredText, "Be brief.")
			if code != 202 || first.Run == nil || again.Run == nil || again.Run.ID != first.Run.ID || again.Delivery != first.Delivery {
				t.Fatalf("first %+v, again %d %+v", first, code, again)
			}
			if code, _ := say("k", deliveredText, "Be long."); code != 422 {
				t.Fatalf("other settings after the answer: %d", code)
			}
			list, err := st.ListRuns(t.Context(), id)
			if err != nil || len(list) != 1 || list[0].Settings == nil || list[0].Settings.Instructions != "Be brief." {
				t.Fatalf("runs %+v %v", list, err)
			}
			if n := deliveredTimes(t, st, id); n != 1 {
				t.Fatalf("delivered %d times", n)
			}
		})
	}
}
