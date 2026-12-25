package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

func TestGitOfASandbox(t *testing.T) {
	sha := strings.Repeat("0123456789", 4)
	var blob, left string // what the runner uploads as its answer, and its name
	var next model.FSResult
	var p *round2Pod
	p, asked := filesPod(t, func(req model.FSRequest) model.FSResult {
		if !next.OK {
			return next
		}
		resp, raw := call(t, "POST", p.s.gateway.URL+"/agent/blobs", "", blob, p.cert)
		if resp.StatusCode/100 != 2 {
			t.Errorf("blob: %d %s", resp.StatusCode, raw)
		}
		var out struct{ Name string }
		_ = json.Unmarshal(raw, &out)
		left = out.Name
		return model.FSResult{OK: true, Blob: left, Size: int64(len(blob))}
	})
	yes := model.FSResult{OK: true}
	no := func(code string) model.FSResult { return model.FSResult{Error: "git says no such file", Code: code} }
	for _, tc := range []struct {
		what, method, path string
		body               any
		answer             model.FSResult
		blob               string
		ask                *model.GitRequest // nil: the runner is not asked
		status             int
		want               string
	}{
		{"status", "GET", "/status", nil, yes, `{"repo":"repo","branch":null,"head":"` + sha + `","files":[]}`, &model.GitRequest{Do: "status"}, 200, `"branch":null`},
		{"commits", "GET", "/commits", nil, yes, `{"commits":[]}`, &model.GitRequest{Do: "commits", Limit: 20}, 200, `"commits":[]`},
		{"too many commits", "GET", "/commits?limit=201", nil, yes, "", nil, 400, CodeBadRequest},
		{"history", "GET", "/history?path=repo/a&limit=3", nil, yes, `{"versions":[]}`, &model.GitRequest{Do: "history", Limit: 3}, 200, `"modified":false`},
		{"history of nothing", "GET", "/history", nil, yes, "", nil, 400, CodeBadRequest},
		{"content", "GET", "/content?path=repo/a&rev=" + sha, nil, yes, "as it was", &model.GitRequest{Do: "content", Rev: sha}, 200, "as it was"},
		{"content of no commit", "GET", "/content?path=repo/a&rev=main", nil, yes, "", nil, 400, CodeBadRequest},
		{"an option for a commit", "GET", "/diff?rev=--output=x", nil, yes, "", nil, 400, CodeBadRequest},
		{"a path upwards", "GET", "/status?path=a/../../b", nil, yes, "", nil, 400, CodeBadRequest},
		{"diff", "GET", "/diff", nil, yes, `{"diff":"+a\n","files":[]}`, &model.GitRequest{Do: "diff"}, 200, `+a`},
		{"no such file", "GET", "/content?path=a&rev=" + sha, nil, no(model.FSNotFound), "", &model.GitRequest{Do: "content", Rev: sha}, 404, CodeNotFound},
		{"no repository", "GET", "/status", nil, no(model.GitNoRepository), "", &model.GitRequest{Do: "status"}, 404, model.GitNoRepository},
		{"an older runner", "GET", "/status", nil, model.FSResult{Error: "unknown operation git"}, "", &model.GitRequest{Do: "status"}, 409, CodeRunnerOutdated},
		{"git fails", "GET", "/status", nil, no(""), "", &model.GitRequest{Do: "status"}, 502, CodeUpstream},
		{"git is slow", "GET", "/status", nil, no(model.GitTooLong), "", &model.GitRequest{Do: "status"}, 504, CodeTimeout},
		{"an answer that is none", "GET", "/status", nil, yes, `<html>`, &model.GitRequest{Do: "status"}, 502, CodeUpstream},

		{"pull", "POST", "/pull", map[string]string{"branch": "main", "sha": sha}, yes, `{"from":"a","to":"b","updated":true}`, &model.GitRequest{Do: "pull", Branch: "main", Rev: sha}, 200, `"updated":true`},
		{"pull of no commit", "POST", "/pull", map[string]string{"sha": "main"}, yes, "", nil, 400, CodeBadRequest},
		{"origin is away", "POST", "/pull", map[string]string{}, no(model.GitFetchFailed), "", &model.GitRequest{Do: "pull"}, 502, CodeUpstream},
		{"diverged", "POST", "/pull", map[string]string{}, no(model.GitDiverged), "", &model.GitRequest{Do: "pull"}, 409, model.GitDiverged},
		{"during a run", "POST", "/pull", map[string]string{}, no(model.GitRunActive), "", &model.GitRequest{Do: "pull"}, 409, model.GitRunActive},
	} {
		next, blob = tc.answer, tc.blob
		resp, raw := call(t, tc.method, p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/git"+tc.path, "t0k", tc.body, nil)
		if resp.StatusCode != tc.status || !strings.Contains(string(raw), tc.want) {
			t.Errorf("%s: %d %s, want %d %s", tc.what, resp.StatusCode, raw, tc.status, tc.want)
		}
		select {
		case req := <-asked:
			if tc.ask == nil || req.Git == nil || *req.Git != *tc.ask {
				t.Errorf("%s: the runner is asked %+v", tc.what, req.Git)
			} else if (tc.ask.Do == model.GitDoPull) != (req.Instance != 0) {
				t.Errorf("%s: for instance %d", tc.what, req.Instance)
			}
		default:
			if tc.ask != nil {
				t.Errorf("%s: the runner is not asked", tc.what)
			}
		}
		if tc.status == http.StatusOK {
			if _, err := p.st.BlobSize(t.Context(), left); err == nil {
				t.Errorf("%s: the answer's blob is left", tc.what)
			}
		}
	}
}

// An answer of git is read within the memory for contents: a pod may upload 25 MiB as one.
func TestGitAnswersTakeTheirMemoryFromTheTransfers(t *testing.T) {
	var p *round2Pod
	taken := make(chan func(), 1)
	p, _ = filesPod(t, func(model.FSRequest) model.FSResult {
		_, raw := call(t, "POST", p.s.gateway.URL+"/agent/blobs", "", `{"repo":"repo","files":[]}`, p.cert)
		var out struct{ Name string }
		_ = json.Unmarshal(raw, &out)
		done, err := p.s.orch.Transfer(t.Context(), p.sb.Tenant, p.s.orch.Cfg.Files.Memory/4) // the tenant's half
		if err != nil {
			t.Error(err)
			done = func() {}
		}
		taken <- done
		return model.FSResult{OK: true, Blob: out.Name}
	})
	answered := make(chan int, 1)
	go func() {
		resp, _ := call(t, "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/git/status", "t0k", nil, nil)
		answered <- resp.StatusCode
	}()
	free := <-taken
	select {
	case code := <-answered:
		t.Errorf("answered %d with the tenant's memory taken", code)
		free()
		return
	case <-time.After(time.Second):
	}
	free()
	if code := <-answered; code != 200 {
		t.Errorf("then %d", code)
	}
}
