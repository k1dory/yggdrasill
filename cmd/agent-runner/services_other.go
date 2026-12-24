//go:build !linux

package main

import "context"

// Services need /proc and a subreaper: this runner never asks for them (the pod is Linux).
func serveServices(context.Context, *client, <-chan struct{}) {}

func supervisorMain() {}
