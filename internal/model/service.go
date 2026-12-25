package model

import "time"

// ServiceState is what a sandbox's service is doing now.
type ServiceState string

const (
	ServiceStarting ServiceState = "starting" // not listening on its port yet, or about to be started again
	ServiceRunning  ServiceState = "running"  // its port listens
	ServiceFailed   ServiceState = "failed"   // given up, see Error; a PUT starts it again
	ServiceStopped  ServiceState = "stopped"  // the sandbox has no pod: it starts with the next one
)

// Service is a command the runner keeps running in the sandbox beside the agent's runs, listening
// on a port (a dev server behind the preview).
type Service struct {
	Name      string       `json:"name"`
	Command   string       `json:"command"`
	Workdir   string       `json:"workdir"` // relative to the workspace, "." its root
	Port      int          `json:"port"`
	Private   bool         `json:"private"` // no preview shows it
	State     ServiceState `json:"state"`
	Error     string       `json:"error,omitempty"`
	Restarts  int          `json:"restarts"`
	Log       string       `json:"log,omitempty"` // the end of its output, only of one service
	CreatedAt time.Time    `json:"created_at"`
	UpdatedAt time.Time    `json:"updated_at"`

	Revision int64 `json:"-"` // new with every change: a report names the one it is about
	Instance int   `json:"-"` // the pod instance the last report came from; 0: none since the change
}

// Spec is the service as the runner gets it.
func (s *Service) Spec() ServiceSpec {
	return ServiceSpec{Name: s.Name, Command: s.Command, Workdir: s.Workdir, Port: s.Port, Revision: s.Revision}
}

// ServiceSpec is what the runner is to keep running.
type ServiceSpec struct {
	Name     string `json:"name"`
	Command  string `json:"command"`
	Workdir  string `json:"workdir"`
	Port     int    `json:"port"`
	Revision int64  `json:"revision"`
}

// ServiceList is the answer of the runner's long poll: every service of its sandbox. Version
// changes whenever the list does.
type ServiceList struct {
	Version  string        `json:"version"`
	Services []ServiceSpec `json:"services"`
}

// ServiceReport is what the runner says about a service.
type ServiceReport struct {
	Revision int64        `json:"revision"`
	State    ServiceState `json:"state"` // starting, running or failed
	Error    string       `json:"error,omitempty"`
	Restarts int          `json:"restarts"`
	Log      string       `json:"log,omitempty"`
}
