package model

// Port is a TCP port something in the sandbox listens on.
type Port struct {
	Port    int    `json:"port"`
	Address string `json:"address"`           // the widest it listens on: 0.0.0.0, ::, 127.0.0.1…
	Public  bool   `json:"public"`            // beyond loopback: a preview or a service's proxy reaches it
	Service string `json:"service,omitempty"` // the declared service of the port
}

// FSPorts is the file operation that lists what listens in the pod (FSResult.Ports).
const FSPorts = "ports"
