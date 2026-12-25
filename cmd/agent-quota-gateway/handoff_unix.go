//go:build unix

package main

import (
	"fmt"
	"net"
	"os"
	"syscall"
)

// dupListener returns a copy of ln's descriptor to pass to a child process.
//
// It avoids TCPListener.File: starting a child with that file switches the
// socket to blocking mode, which this process's own listener shares. An Accept
// could then block in the kernel, and closing the listener would wait for it.
func dupListener(ln net.Listener) (*os.File, error) {
	tcp, ok := ln.(*net.TCPListener)
	if !ok {
		return nil, fmt.Errorf("cannot pass on a %T", ln)
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return nil, err
	}
	var dup int
	var dupErr error
	if err := raw.Control(func(fd uintptr) {
		syscall.ForkLock.RLock()
		defer syscall.ForkLock.RUnlock()
		if dup, dupErr = syscall.Dup(int(fd)); dupErr == nil {
			syscall.CloseOnExec(dup)
		}
	}); err != nil {
		return nil, err
	}
	if dupErr != nil {
		return nil, os.NewSyscallError("dup", dupErr)
	}
	return os.NewFile(uintptr(dup), "listener"), nil
}

func closeOnExec(fd uintptr) { syscall.CloseOnExec(int(fd)) }
