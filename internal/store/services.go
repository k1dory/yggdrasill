package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/model"
)

// Services are the commands kept running in a sandbox (model.Service). They go with the sandbox.
type Services interface {
	// PutService declares a service or replaces the one of its name, which gets a new Revision and
	// no state. The same service again changes nothing, unless it has failed: then it is started
	// again (a new Revision); Private alone changes without a restart. ErrPortTaken when another
	// service of the sandbox has the port, ErrServicePrivate when the preview has it and s is private,
	// ErrTooMany when a new one would be over max, ErrNotFound without the sandbox.
	PutService(ctx context.Context, sandboxID string, s model.Service, max int) (out *model.Service, created bool, err error)
	GetService(ctx context.Context, sandboxID, name string) (*model.Service, error)
	// ListServices is every service of the sandbox by name, without the logs.
	ListServices(ctx context.Context, sandboxID string) ([]*model.Service, error)
	DeleteService(ctx context.Context, sandboxID, name string) error
	// ReportService records what the runner of a pod instance says. ErrNotFound without the
	// service, ErrConflict when it changed since the revision reported, or a later instance reported.
	ReportService(ctx context.Context, sandboxID, name string, instance int, r model.ServiceReport) error
	// SeeServicesRunner records that the runner of the instance asks for services; ServicesRunner is
	// the last such instance, 0 without any.
	SeeServicesRunner(ctx context.Context, sandboxID string, instance int) error
	ServicesRunner(ctx context.Context, sandboxID string) (int, error)
	// TouchSandboxByEgress is TouchSandbox for a request that left the sandbox. In a sandbox with
	// services it counts only while a run is in progress: a service that talks to the outside does
	// not keep the sandbox awake.
	TouchSandboxByEgress(ctx context.Context, id string, at time.Time) error
}

// ErrPortTaken: another service of the sandbox has the port. ErrServicePrivate: the preview has the
// port of a private service.
var (
	ErrPortTaken      = fmt.Errorf("%w: another service of the sandbox has the port", ErrConflict)
	ErrServicePrivate = fmt.Errorf("%w: a private service and the preview cannot have the same port", ErrConflict)
)

const (
	serviceHead = `name, command, workdir, port, private, state, error, restarts, created_at, updated_at, revision, instance`
	serviceCols = serviceHead + `, log`
)

func scanService(row pgx.Row) (*model.Service, error) {
	var s model.Service
	err := row.Scan(&s.Name, &s.Command, &s.Workdir, &s.Port, &s.Private, &s.State, &s.Error, &s.Restarts, &s.CreatedAt, &s.UpdatedAt, &s.Revision, &s.Instance, &s.Log)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}

// sameService: a PUT of want changes nothing about have.
func sameService(have, want *model.Service) bool {
	return have.Command == want.Command && have.Workdir == want.Workdir && have.Port == want.Port && have.State != model.ServiceFailed
}

// placeService finds the service s replaces (nil: it is new) and checks the port and the limit.
func placeService(all []*model.Service, s *model.Service, max int) (*model.Service, error) {
	var old *model.Service
	for _, have := range all {
		if have.Name == s.Name {
			old = have
		} else if have.Port == s.Port {
			return nil, fmt.Errorf("%w: %d is of %s", ErrPortTaken, s.Port, have.Name)
		}
	}
	if old == nil && len(all) >= max {
		return nil, ErrTooMany
	}
	return old, nil
}

func (p *Postgres) PutService(ctx context.Context, sandboxID string, s model.Service, max int) (out *model.Service, created bool, err error) {
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		// The sandbox's row serialises the changes of its services, and keeps it from going away.
		var preview int
		err := tx.QueryRow(ctx, `SELECT COALESCE(preview_port, 0) FROM sandboxes WHERE id=$1 FOR NO KEY UPDATE`, sandboxID).Scan(&preview)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if s.Private && s.Port == preview {
			return ErrServicePrivate
		}
		all, err := listServices(ctx, tx, sandboxID)
		if err != nil {
			return err
		}
		old, err := placeService(all, &s, max)
		if err != nil {
			return err
		}
		if old != nil && sameService(old, &s) {
			out = old
			if old.Private != s.Private {
				out, err = scanService(tx.QueryRow(ctx, `UPDATE services SET private=$3, updated_at=$4 WHERE sandbox_id=$1 AND name=$2 RETURNING `+serviceCols, sandboxID, s.Name, s.Private, time.Now()))
			}
			return err
		}
		created = old == nil
		out, err = scanService(tx.QueryRow(ctx, `INSERT INTO services (sandbox_id, name, command, workdir, port, revision, created_at, updated_at, private)
			VALUES ($1, $2, $3, $4, $5, nextval('service_revisions'), $6, $6, $7)
			ON CONFLICT (sandbox_id, name) DO UPDATE SET command=EXCLUDED.command, workdir=EXCLUDED.workdir, port=EXCLUDED.port, private=EXCLUDED.private,
				revision=EXCLUDED.revision, updated_at=EXCLUDED.updated_at, instance=0, state='', error='', restarts=0, log=''
			RETURNING `+serviceCols, sandboxID, s.Name, s.Command, s.Workdir, s.Port, time.Now(), s.Private))
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return out, created, nil
}

func (p *Postgres) GetService(ctx context.Context, sandboxID, name string) (*model.Service, error) {
	return scanService(p.pool.QueryRow(ctx, `SELECT `+serviceCols+` FROM services WHERE sandbox_id=$1 AND name=$2`, sandboxID, name))
}

func (p *Postgres) ListServices(ctx context.Context, sandboxID string) ([]*model.Service, error) {
	return listServices(ctx, p.pool, sandboxID)
}

func listServices(ctx context.Context, q interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, sandboxID string) ([]*model.Service, error) {
	rows, err := q.Query(ctx, `SELECT `+serviceHead+`, '' FROM services WHERE sandbox_id=$1 ORDER BY name COLLATE "C"`, sandboxID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*model.Service, error) { return scanService(row) })
}

func (p *Postgres) DeleteService(ctx context.Context, sandboxID, name string) error {
	tag, err := p.pool.Exec(ctx, `DELETE FROM services WHERE sandbox_id=$1 AND name=$2`, sandboxID, name)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (p *Postgres) ReportService(ctx context.Context, sandboxID, name string, instance int, r model.ServiceReport) error {
	tag, err := p.pool.Exec(ctx, `UPDATE services SET instance=$4, state=$5, error=$6, restarts=$7, log=$8
		WHERE sandbox_id=$1 AND name=$2 AND revision=$3 AND instance<=$4`, sandboxID, name, r.Revision, instance, r.State, r.Error, r.Restarts, r.Log)
	if err != nil || tag.RowsAffected() > 0 {
		return err
	}
	if _, err := p.GetService(ctx, sandboxID, name); err != nil {
		return err
	}
	return errStaleReport
}

var errStaleReport = fmt.Errorf("%w: the service changed since", ErrConflict)

func (p *Postgres) SeeServicesRunner(ctx context.Context, sandboxID string, instance int) error {
	_, err := p.pool.Exec(ctx, `UPDATE sandboxes SET services_runner=$2 WHERE id=$1 AND services_runner<$2`, sandboxID, instance)
	return err
}

func (p *Postgres) ServicesRunner(ctx context.Context, sandboxID string) (n int, err error) {
	err = p.pool.QueryRow(ctx, `SELECT services_runner FROM sandboxes WHERE id=$1`, sandboxID).Scan(&n)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	return n, err
}

func (p *Postgres) TouchSandboxByEgress(ctx context.Context, id string, at time.Time) error {
	_, err := p.pool.Exec(ctx, `UPDATE sandboxes SET last_activity=GREATEST(last_activity, $2) WHERE id=$1
		AND (NOT EXISTS (SELECT 1 FROM services WHERE sandbox_id=$1) OR EXISTS (SELECT 1 FROM runs WHERE sandbox_id=$1 AND status=$3))`, id, at, model.RunRunning)
	return err
}

// memServices are the services of one sandbox, by name.
type memServices struct {
	all    []*model.Service
	runner int
}

func (m *Memory) servicesLocked(sandboxID string) (*memServices, error) {
	if _, ok := m.sandboxes[sandboxID]; !ok {
		return nil, ErrNotFound
	}
	if m.services[sandboxID] == nil {
		m.services[sandboxID] = &memServices{}
	}
	return m.services[sandboxID], nil
}

func (m *Memory) privatePortLocked(sandboxID string, port int) bool {
	in := m.services[sandboxID]
	return in != nil && slices.ContainsFunc(in.all, func(s *model.Service) bool { return s.Private && s.Port == port })
}

func (m *Memory) serviceLocked(sandboxID, name string) (*model.Service, error) {
	in, err := m.servicesLocked(sandboxID)
	if err != nil {
		return nil, err
	}
	for _, s := range in.all {
		if s.Name == name {
			return s, nil
		}
	}
	return nil, ErrNotFound
}

func (m *Memory) PutService(_ context.Context, sandboxID string, s model.Service, max int) (*model.Service, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	in, err := m.servicesLocked(sandboxID)
	if err != nil {
		return nil, false, err
	}
	if p := m.sandboxes[sandboxID].Preview; s.Private && p != nil && p.Port == s.Port {
		return nil, false, ErrServicePrivate
	}
	old, err := placeService(in.all, &s, max)
	if err != nil {
		return nil, false, err
	}
	if old != nil && sameService(old, &s) {
		if old.Private != s.Private {
			old.Private, old.UpdatedAt = s.Private, time.Now()
		}
		out := *old
		return &out, false, nil
	}
	m.serviceRev++
	now := time.Now()
	put := model.Service{Name: s.Name, Command: s.Command, Workdir: s.Workdir, Port: s.Port, Private: s.Private, Revision: m.serviceRev, CreatedAt: now, UpdatedAt: now}
	if old != nil {
		put.CreatedAt = old.CreatedAt
		*old = put
	} else {
		in.all = append(in.all, new(put))
		slices.SortFunc(in.all, func(a, b *model.Service) int { return strings.Compare(a.Name, b.Name) })
	}
	return &put, old == nil, nil
}

func (m *Memory) GetService(_ context.Context, sandboxID, name string) (*model.Service, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, err := m.serviceLocked(sandboxID, name)
	if err != nil {
		return nil, err
	}
	out := *s
	return &out, nil
}

func (m *Memory) ListServices(_ context.Context, sandboxID string) (out []*model.Service, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if in := m.services[sandboxID]; in != nil {
		for _, s := range in.all {
			c := *s
			c.Log = ""
			out = append(out, &c)
		}
	}
	return out, nil
}

func (m *Memory) DeleteService(_ context.Context, sandboxID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.serviceLocked(sandboxID, name); err != nil {
		return err
	}
	in := m.services[sandboxID]
	in.all = slices.DeleteFunc(in.all, func(s *model.Service) bool { return s.Name == name })
	return nil
}

func (m *Memory) ReportService(_ context.Context, sandboxID, name string, instance int, r model.ServiceReport) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, err := m.serviceLocked(sandboxID, name)
	if err != nil {
		return err
	}
	if s.Revision != r.Revision || s.Instance > instance {
		return errStaleReport
	}
	s.Instance, s.State, s.Error, s.Restarts, s.Log = instance, r.State, r.Error, r.Restarts, r.Log
	return nil
}

func (m *Memory) SeeServicesRunner(_ context.Context, sandboxID string, instance int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if in, err := m.servicesLocked(sandboxID); err == nil {
		in.runner = max(in.runner, instance)
	}
	return nil
}

func (m *Memory) ServicesRunner(_ context.Context, sandboxID string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	in, err := m.servicesLocked(sandboxID)
	if err != nil {
		return 0, err
	}
	return in.runner, nil
}

func (m *Memory) TouchSandboxByEgress(ctx context.Context, id string, at time.Time) error {
	m.mu.Lock()
	in := m.services[id]
	quiet := in != nil && len(in.all) > 0
	for _, r := range m.runs {
		if r.SandboxID == id && r.Status == model.RunRunning {
			quiet = false
		}
	}
	m.mu.Unlock()
	if quiet {
		return nil
	}
	return m.TouchSandbox(ctx, id, at)
}
