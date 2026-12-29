package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
)

func TestRunCmdsPreservesScriptExitAndStops(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "unexpected")
	task := ExecTask{
		Net: true,
		Cmds: []Cmd{
			{Args: []string{"/bin/sh", "-c", "exit 7"}},
			{Args: []string{"/bin/sh", "-c", `echo ran > "$1"`, "sh", marker}},
		},
	}

	if code := runCmds(task); code != 7 {
		t.Fatalf("script exit=%d, want 7", code)
	}

	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("command after failure ran: %v", err)
	}
}

func TestMissingExecutableFinishesTask(t *testing.T) {
	task := ExecTask{
		Net:  true,
		Cmds: []Cmd{{Args: []string{filepath.Join(t.TempDir(), "missing-command")}}},
	}
	exc := Try(func() {
		runCmds(task)
	})

	if !errors.Is(exc.AsError(), os.ErrNotExist) {
		t.Fatalf("exception=%v, want spawn failure", exc)
	}

	if code := runFailureExitCode(exc); code != 1 {
		t.Fatalf("missing executable exit=%d, want 1", code)
	}
}

func TestRunFailureExitCode(t *testing.T) {
	for cause, want := range map[error]int{
		syscall.ENOENT:  1,
		syscall.ENOTDIR: 1,
		syscall.ENOEXEC: 1,
		syscall.EACCES:  1,
		syscall.E2BIG:   1,
		syscall.EAGAIN:  InfraExitCode,
		syscall.ENOMEM:  InfraExitCode,
		syscall.EMFILE:  InfraExitCode,
	} {
		err := New(&os.PathError{Op: "fork/exec", Path: "/bin/sh", Err: cause})

		if got := runFailureExitCode(err); got != want {
			t.Errorf("%v: exit=%d, want %d", cause, got, want)
		}
	}
}

func TestBuildCommandUsesGraphPath(t *testing.T) {
	dir := t.TempDir()
	c := Cmd{Args: []string{"sh", "-e"}, Env: map[string]string{"PATH": dir}}
	exc := Try(func() { buildCommand(c) })

	if !errors.Is(exc.AsError(), exec.ErrNotFound) || runFailureExitCode(exc) != 1 {
		t.Fatalf("missing graph sh must fail without using host sh: %v", exc)
	}

	sh := filepath.Join(dir, "sh")
	Throw(os.WriteFile(sh, []byte("#!/bin/sh\nexit 7\n"), 0755))
	c.Env["PATH"] = t.TempDir() + ":" + dir
	cmd := buildCommand(c)

	if cmd.Path != sh || cmd.Args[0] != "sh" || cmd.Args[1] != "-e" {
		t.Fatalf("path=%q argv=%q", cmd.Path, cmd.Args)
	}
}

func TestRunCmdsNamespaces(t *testing.T) {
	if file := os.Getenv("MOLOT_TEST_NS_FILE"); file != "" {
		net := Throw2(os.Readlink("/proc/self/ns/net"))
		user := Throw2(os.Readlink("/proc/self/ns/user"))
		data := fmt.Sprintf("%s %s %d %d", net, user, os.Geteuid(), os.Getegid())
		Throw(os.WriteFile(file, []byte(data), 0600))

		return
	}

	self := Throw2(os.Executable())
	net := Throw2(os.Readlink("/proc/self/ns/net"))
	user := Throw2(os.Readlink("/proc/self/ns/user"))

	for _, allowNet := range []bool{true, false} {
		t.Run(fmt.Sprintf("net=%t", allowNet), func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "ns")
			task := ExecTask{
				Net: allowNet,
				Cmds: []Cmd{{
					Args: []string{self, "-test.run=^TestRunCmdsNamespaces$"},
					Env:  map[string]string{"MOLOT_TEST_NS_FILE": file},
				}},
			}
			exc := Try(func() {
				if code := runCmds(task); code != 0 {
					t.Fatalf("exit=%d", code)
				}
			})

			if !allowNet && errors.Is(exc.AsError(), syscall.EPERM) {
				t.Skip("user/network namespaces unavailable")
			}

			if exc != nil {
				t.Fatal(exc)
			}

			var childNet, childUser string
			var uid, gid int
			_, err := fmt.Sscan(string(Throw2(os.ReadFile(file))), &childNet, &childUser, &uid, &gid)
			Throw(err)

			if (childNet == net) != allowNet || (childUser == user) != allowNet {
				t.Fatalf("parent=%s %s child=%s %s", net, user, childNet, childUser)
			}

			if !allowNet && (uid != 0 || gid != 0) {
				t.Fatalf("isolated uid=%d gid=%d, want 0:0", uid, gid)
			}
		})
	}
}
