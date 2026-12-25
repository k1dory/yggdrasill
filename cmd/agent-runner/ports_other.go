//go:build !linux

package main

import (
	"errors"

	"agent-sandbox/internal/model"
)

// The pod is Linux.
func listeningPorts() ([]model.Port, error) { return nil, errors.New("not on this system") }
