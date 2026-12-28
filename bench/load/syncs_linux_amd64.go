package main

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"syscall"
)

// syncCounter runs programs under ptrace and counts each call that makes data
// durable. The kernel gives the count, not the program. A traced program is
// many times slower, so its throughput means nothing.
type syncCounter struct {
	mu     sync.Mutex
	counts map[int]int // by process id
}

func (s *syncCounter) total() (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.counts {
		n += c
	}
	return n
}

func isSync(call uint64) bool {
	switch call {
	case syscall.SYS_FSYNC, syscall.SYS_FDATASYNC, syscall.SYS_MSYNC, syscall.SYS_SYNC_FILE_RANGE, syscall.SYS_SYNC, 306: // syncfs
		return true
	}
	return false
}

// start starts all programs and follows them until they end. All of ptrace must
// happen on the thread that started them.
func (s *syncCounter) start(cmds []*exec.Cmd) error {
	s.counts = map[int]int{}
	started := make(chan error)
	go func() {
		runtime.LockOSThread()
		for _, cmd := range cmds {
			cmd.SysProcAttr.Ptrace = true
			err := cmd.Start()
			if err == nil {
				err = follow(cmd.Process.Pid)
			}
			if err != nil {
				started <- err
				return
			}
		}
		started <- nil
		s.loop()
	}()
	return <-started
}

// follow waits for the stop after exec and asks for all threads and calls.
func follow(pid int) error {
	var ws syscall.WaitStatus
	if _, err := syscall.Wait4(pid, &ws, syscall.WALL, nil); err != nil {
		return err
	}
	const sysGood = 1
	if err := syscall.PtraceSetOptions(pid, syscall.PTRACE_O_TRACECLONE|syscall.PTRACE_O_TRACEEXEC|sysGood); err != nil {
		return fmt.Errorf("ptrace: %w", err)
	}
	return syscall.PtraceSyscall(pid, 0)
}

func (s *syncCounter) loop() {
	const ownChildren = 0x20000000 // __WNOTHREAD
	process := map[int]int{}       // of each thread
	for {
		var ws syscall.WaitStatus
		tid, err := syscall.Wait4(-1, &ws, syscall.WALL|ownChildren, nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return // no child is left
		}
		if !ws.Stopped() {
			continue
		}
		known := process[tid] != 0
		if !known {
			process[tid] = processOf(tid)
		}
		sig := 0
		switch stop := ws.StopSignal(); {
		case stop == syscall.SIGTRAP|0x80:
			var regs syscall.PtraceRegs
			// A call stops two times. At its start the result is ENOSYS.
			if syscall.PtraceGetRegs(tid, &regs) == nil && isSync(regs.Orig_rax) && int64(regs.Rax) == -int64(syscall.ENOSYS) {
				s.mu.Lock()
				s.counts[process[tid]]++
				s.mu.Unlock()
			}
		case stop == syscall.SIGTRAP, stop == syscall.SIGSTOP && !known:
			// Made by ptrace, for a new program or a new thread.
		default:
			sig = int(stop)
		}
		_ = syscall.PtraceSyscall(tid, sig)
	}
}

func processOf(tid int) int {
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", tid))
	_, rest, _ := strings.Cut(string(b), "\nTgid:")
	pid := tid
	_, _ = fmt.Sscan(rest, &pid)
	return pid
}
