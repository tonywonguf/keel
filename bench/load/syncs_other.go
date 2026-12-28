//go:build !(linux && amd64)

package main

import (
	"errors"
	"os/exec"
)

type syncCounter struct{}

func (*syncCounter) total() int { return 0 }

func (*syncCounter) start([]*exec.Cmd) error {
	return errors.New("-count-syncs works only on linux/amd64")
}
