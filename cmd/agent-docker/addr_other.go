//go:build !linux

package main

import "errors"

func addLoopbackAddress(string) error { return errors.New("the engine runs on Linux only") }
