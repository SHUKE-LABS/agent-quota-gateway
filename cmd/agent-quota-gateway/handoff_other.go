//go:build !unix

package main

import (
	"errors"
	"net"
	"os"
)

func dupListener(net.Listener) (*os.File, error) {
	return nil, errors.New("not supported on this platform")
}

func closeOnExec(uintptr) {}
