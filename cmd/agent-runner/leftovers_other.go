//go:build !linux

package main

// detached: without /proc only the harness's process group is ended (the pod is Linux).
func detached() []int { return nil }
