package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"agent-sandbox/internal/ca"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

const (
	maxServices       = 3 // per sandbox
	maxServiceCommand = 4096
	maxServiceWorkdir = 1024
	maxServiceError   = 1000
	maxServiceLog     = 32 << 10
	runnerPort        = 4480 // the runner's own bridge to the gateway (cmd/agent-runner)
)

// servicesPoll is how often a waiting runner's list is looked up again: a declared service starts
// within it. servicesGrace is how long a runner has to ask for services before it is taken for one
// of an older release, which never does; it also asks again only once a minute after an older
// control plane told it that there are none.
const (
	servicesPoll  = time.Second
	servicesGrace = 2 * time.Minute
)

// ErrRunnerOutdated: the sandbox's runner is of a release that knows no services.
var ErrRunnerOutdated = fmt.Errorf("%w: the sandbox's runner is of an older release and keeps no services; put the sandbox to sleep and wake it on a current agent image", ErrConflict)

var serviceName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$`)

// serviceWorkdir is a workdir as it is kept: relative to the workspace. Unlike a file's path one
// that would leave the workspace is refused, not read as inside it: the command would run elsewhere
// than its author said. Links are the runner's to refuse, when it opens the directory.
func serviceWorkdir(p string) (string, error) {
	rel := p
	if strings.HasPrefix(p, "/") {
		in, ok := strings.CutPrefix(path.Clean(p)+"/", "/workspace/")
		if !ok {
			return "", fmt.Errorf("%w: workdir %q is outside /workspace", ErrBadRequest, p)
		}
		rel = in
	}
	rel = path.Clean(rel)
	if rel == ".." || strings.HasPrefix(rel, "../") {
		return "", fmt.Errorf("%w: workdir %q is outside the workspace", ErrBadRequest, p)
	}
	return rel, nil
}

func checkService(s *model.Service) (err error) {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrBadRequest}, a...)...)
	}
	for field, v := range map[string]string{"command": s.Command, "workdir": s.Workdir} {
		if strings.ContainsRune(v, 0) || !utf8.ValidString(v) {
			return bad("%s: not text", field)
		}
	}
	switch {
	case !serviceName.MatchString(s.Name):
		return bad("name: up to 32 of a-z, 0-9 and -, neither first nor last a -")
	case strings.TrimSpace(s.Command) == "":
		return bad("command is required")
	case len(s.Command) > maxServiceCommand:
		return bad("command: at most %d bytes", maxServiceCommand)
	case len(s.Workdir) > maxServiceWorkdir:
		return bad("workdir: at most %d bytes", maxServiceWorkdir)
	case s.Port < 1 || s.Port > 65535:
		return bad("port must be 1..65535")
	case s.Port == runnerPort:
		return bad("port %d is the sandbox's own", runnerPort)
	}
	s.Workdir, err = serviceWorkdir(s.Workdir)
	return err
}

// PutService declares a service of the sandbox (store.PutService). It does not wake the sandbox: a
// sleeping one starts its services with its next pod.
func (o *Orchestrator) PutService(ctx context.Context, sb *model.Sandbox, s model.Service, private *bool) (*model.Service, bool, error) {
	if err := checkService(&s); err != nil {
		return nil, false, err
	}
	if sb.Status == model.StatusDeleting {
		return nil, false, fmt.Errorf("%w: sandbox is being deleted", ErrConflict)
	}
	outdated, err := o.runnerOutdated(ctx, sb)
	if err != nil {
		return nil, false, err
	}
	if outdated {
		return nil, false, ErrRunnerOutdated
	}
	out, created, err := o.Store.PutService(ctx, sb.ID, s, private, maxServices)
	if errors.Is(err, store.ErrTooMany) {
		return nil, false, fmt.Errorf("%w: a sandbox has at most %d services", ErrQuota, maxServices)
	}
	if err != nil {
		return nil, false, err
	}
	serviceState(sb, out, false)
	return out, created, nil
}

// Service is one service with the end of its log.
func (o *Orchestrator) Service(ctx context.Context, sb *model.Sandbox, name string) (*model.Service, error) {
	s, err := o.Store.GetService(ctx, sb.ID, name)
	if err != nil {
		return nil, err
	}
	outdated, err := o.runnerOutdated(ctx, sb)
	if err != nil {
		return nil, err
	}
	serviceState(sb, s, outdated)
	return s, nil
}

// Services are the sandbox's services by name, without the logs.
func (o *Orchestrator) Services(ctx context.Context, sb *model.Sandbox) ([]*model.Service, error) {
	all, err := o.Store.ListServices(ctx, sb.ID)
	if err != nil || len(all) == 0 {
		return []*model.Service{}, err
	}
	outdated, err := o.runnerOutdated(ctx, sb)
	if err != nil {
		return nil, err
	}
	for _, s := range all {
		serviceState(sb, s, outdated)
	}
	return all, nil
}

// PreviewService is the service on the preview's port, nil without one.
func (o *Orchestrator) PreviewService(ctx context.Context, sb *model.Sandbox) (*model.Service, error) {
	all, err := o.Services(ctx, sb)
	if err != nil || sb.Preview == nil {
		return nil, err
	}
	for _, s := range all {
		if s.Port == sb.Preview.Port {
			return s, nil
		}
	}
	return nil, nil
}

// serviceState turns the last report about s into its state now: a report counts only while the pod
// it came from is the sandbox's.
func serviceState(sb *model.Sandbox, s *model.Service, outdated bool) {
	reported := s.Instance != 0 && s.Instance == sb.Instance
	switch sb.Status {
	case model.StatusRunning:
		if reported {
			return
		}
		s.State, s.Error, s.Restarts = model.ServiceStarting, "", 0
		if outdated {
			s.State, s.Error = model.ServiceFailed, ErrRunnerOutdated.Error()
		}
	case model.StatusCreating, model.StatusWaking:
		s.State, s.Error, s.Restarts = model.ServiceStarting, "", 0
	default:
		s.State, s.Error, s.Restarts = model.ServiceStopped, "", 0
	}
}

// runnerOutdated says whether the running sandbox's runner had its time to ask for services and
// did not.
func (o *Orchestrator) runnerOutdated(ctx context.Context, sb *model.Sandbox) (bool, error) {
	if sb.Status != model.StatusRunning || sb.Instance == 0 {
		return false, nil
	}
	seen, err := o.Store.ServicesRunner(ctx, sb.ID)
	if err != nil || seen >= sb.Instance {
		return false, err
	}
	all, err := o.Store.ListInstances(ctx, sb.ID)
	if err != nil {
		return false, err
	}
	for _, in := range all {
		if in.N == sb.Instance {
			return time.Since(in.IssuedAt.Add(ca.Backdate)) > servicesGrace, nil
		}
	}
	return false, nil
}

// RunnerServices is the long poll of a pod's runner: the sandbox's services once they differ from
// the version it knows, nil when they do not within wait. Asking is what tells a runner that keeps
// services from an older one; it is no activity of the sandbox.
func (o *Orchestrator) RunnerServices(ctx context.Context, sandboxID string, instance int, known string, wait time.Duration) (*model.ServiceList, error) {
	if err := o.Store.SeeServicesRunner(ctx, sandboxID, instance); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(wait)
	for {
		all, err := o.Store.ListServices(ctx, sandboxID)
		if err != nil {
			return nil, err
		}
		list := &model.ServiceList{Version: "0", Services: []model.ServiceSpec{}}
		for _, s := range all {
			list.Version += "." + strconv.FormatInt(s.Revision, 10)
			list.Services = append(list.Services, s.Spec())
		}
		if list.Version != known {
			return list, nil
		}
		if time.Now().Add(servicesPoll).After(deadline) {
			return nil, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(servicesPoll):
		}
	}
}

// ReportService records what the runner says of a service; it is no activity of the sandbox.
func (o *Orchestrator) ReportService(ctx context.Context, sandboxID, name string, instance int, r model.ServiceReport) error {
	switch r.State {
	case model.ServiceStarting, model.ServiceRunning, model.ServiceFailed:
	default:
		return fmt.Errorf("%w: state must be starting, running or failed", ErrBadRequest)
	}
	if r.Restarts < 0 || r.Restarts > 1<<30 {
		return fmt.Errorf("%w: restarts out of range", ErrBadRequest)
	}
	r.Error, r.Log = lastText(r.Error, maxServiceError), lastText(r.Log, maxServiceLog)
	return o.Store.ReportService(ctx, sandboxID, name, instance, r)
}

// lastText is the end of s, at most n bytes, as text the store takes.
func lastText(s string, n int) string {
	if len(s) > n {
		s = s[len(s)-n:]
		for len(s) > 0 && !utf8.RuneStart(s[0]) {
			s = s[1:]
		}
	}
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

// EgressActivity is the orchestrator as the gateway's authorizer records activity with it: see
// store.TouchSandboxByEgress.
type EgressActivity struct{ *Orchestrator }

func (e EgressActivity) Touch(ctx context.Context, id string) {
	_ = e.Store.TouchSandboxByEgress(ctx, id, time.Now())
}
