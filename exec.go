package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// InfraExitCode is paired with gorn ignite --retry-error. Reserve it
// for worker failures where a new attempt may succeed. Missing inputs
// and invalid build commands must finish the task.
const InfraExitCode = 100

type ExecTask struct {
	UID     string    `json:"uid"`
	InDirs  []string  `json:"in_dirs"`
	OutDir  string    `json:"out_dir"`
	Cmds    []Cmd     `json:"cmds"`
	Net     bool      `json:"net,omitempty"`
	Predict []Predict `json:"predict,omitempty"`
}

func execMain(args []string) {
	if len(args) > 1 {
		ThrowFmt("usage: molot exec [task.json]   (or task JSON on stdin)")
	}

	task := readExecTask(args)
	var store *storeClient

	cwd := Throw2(os.Getwd())

	Try(func() {
		store = newStoreClient(os.Getenv("MOLOT_STORE_ENDPOINT"))
		setupNamespace(cwd, task)
		fetchDeps(store, cwd, task.InDirs)
	}).Catch(func(exc *Exception) {
		fmt.Fprintln(os.Stderr, "molot exec: infra (setup/fetch):", exc.Error())
		os.Exit(fetchFailureExitCode(exc))
	})

	Try(func() {
		Throw(os.Chdir("/"))
		scriptExit := runCmds(task)

		if scriptExit != 0 {
			fmt.Fprintln(os.Stderr, "molot exec: script exit", scriptExit)
			os.Exit(scriptExit)
		}
	}).Catch(func(exc *Exception) {
		code := runFailureExitCode(exc)

		if code == InfraExitCode {
			fmt.Fprintln(os.Stderr, "molot exec: infra (run):", exc.Error())
		} else {
			fmt.Fprintln(os.Stderr, "molot exec: cannot run build command:", exc.Error())
		}

		os.Exit(code)
	})

	Try(func() {
		verifyPredict(task)
	}).Catch(func(exc *Exception) {
		fmt.Fprintln(os.Stderr, "molot exec: predict mismatch:", exc.Error())
		os.Exit(1)
	})

	Try(func() {
		pushOutput(store, cwd, task)
	}).Catch(func(exc *Exception) {
		fmt.Fprintln(os.Stderr, "molot exec: infra (push):", exc.Error())
		os.Exit(InfraExitCode)
	})
}

func fetchFailureExitCode(exc *Exception) int {
	var status *HTTPError

	if errors.As(exc, &status) && status.Status == http.StatusNotFound {
		return 1
	}

	return InfraExitCode
}

func runFailureExitCode(err error) int {
	for _, cause := range []error{
		exec.ErrNotFound, unix.ENOENT, unix.ENOTDIR, unix.ENOEXEC,
		unix.EACCES, unix.ELOOP, unix.ENAMETOOLONG, unix.E2BIG,
	} {
		if errors.Is(err, cause) {
			return 1
		}
	}

	return InfraExitCode
}

func readExecTask(args []string) ExecTask {
	if len(args) != 0 {
		ThrowFmt("usage: molot exec   (task JSON on stdin)")
	}

	raw := Throw2(io.ReadAll(os.Stdin))

	var t ExecTask
	Throw(json.Unmarshal(raw, &t))

	if t.UID == "" {
		ThrowFmt("exec: task.uid is empty")
	}

	if t.OutDir == "" {
		ThrowFmt("exec: task.out_dir is empty")
	}

	return t
}

// parseUIDFromStorePath strips the `/ix/store/<uid>-<name>` prefix
// down to <uid>. ExecTask.InDirs are these full paths; the S3 result.zstd
// object key is keyed by the bare uid.
func parseUIDFromStorePath(p string) string {
	base := filepath.Base(p)
	idx := strings.Index(base, "-")

	if idx <= 0 {
		ThrowFmt("cannot parse uid from store path %q", p)
	}

	return base[:idx]
}

// setupNamespace ports the mount choreography that wrap.sh.tmpl used to
// do via shell. Runs inside the user+mount namespace gorn-wrap already
// unshared (CAP_SYS_ADMIN granted there), which lets us mount tmpfs +
// overlayfs + rbinds without escalation. Order matters — opaque xattrs
// must be set on upper-paths BEFORE the overlay is mounted, since
// userxattr mode rejects user.overlay.* writes routed through the
// overlay itself.
func setupNamespace(cwd string, t ExecTask) {
	ovl := cwd + "/ovl"
	Throw(os.MkdirAll(ovl, 0755))
	Throw(unix.Mount("tmpfs", ovl, "tmpfs", 0, ""))

	upper := ovl + "/upper"
	work := ovl + "/work"
	Throw(os.MkdirAll(upper, 0755))
	Throw(os.MkdirAll(work, 0755))

	for _, in := range t.InDirs {
		markOpaque(filepath.Join(upper, filepath.Base(in)))
	}

	markOpaque(filepath.Join(upper, filepath.Base(t.OutDir)))
	preserveSystemTools(ovl, "/ix/store", "/bin", filepath.Base(t.OutDir))

	overlayOpts := fmt.Sprintf("lowerdir=/ix/store,upperdir=%s,workdir=%s,userxattr", upper, work)
	Throw(unix.Mount("overlay", "/ix/store", "overlay", 0, overlayOpts))

	Throw(unix.Mount("tmpfs", "/ix/build", "tmpfs", 0, ""))

	Throw(unix.Mount("/proc", "/proc", "", uintptr(unix.MS_BIND|unix.MS_REC), ""))
	Throw(unix.Mount("/sys", "/sys", "", uintptr(unix.MS_BIND|unix.MS_REC), ""))
	Throw(unix.Mount("/dev", "/dev", "", uintptr(unix.MS_BIND|unix.MS_REC), ""))

	Throw(os.MkdirAll("/dev/shm", 0755))
	Throw(unix.Mount("tmpfs", "/dev/shm", "tmpfs", 0, ""))
}

// On IX, /bin resolves to a realm inside the store. Its symlinks can
// point into the very package we're rebuilding. Keep those links working
// for absolute paths (notably #!/bin/sh and #!/usr/bin/env) without
// exposing old files in the new output or changing the installed realm.
func preserveSystemTools(ovl, store, bin, packageDir string) {
	out := filepath.Join(store, packageDir)
	tools := filepath.Join(out, "bin")
	info, err := os.Lstat(tools)

	if errors.Is(err, os.ErrNotExist) {
		return
	}

	Throw(err)

	if !info.IsDir() {
		return
	}

	realm := Throw2(filepath.EvalSymlinks(bin))
	rel := Throw2(filepath.Rel(store, realm))

	if !filepath.IsLocal(rel) || strings.HasPrefix(realm, out+"/") {
		return
	}

	shadow := filepath.Join(ovl, "upper", rel)
	saved := filepath.Join(ovl, "host-bin")
	mounted := false

	for _, entry := range Throw2(os.ReadDir(realm)) {
		if entry.Type()&os.ModeSymlink == 0 {
			continue
		}

		target := Throw2(os.Readlink(filepath.Join(realm, entry.Name())))

		if filepath.Dir(target) != tools {
			continue
		}

		if !mounted {
			Throw(os.MkdirAll(shadow, 0755))
			Throw(os.Mkdir(saved, 0755))
			Throw(unix.Mount(tools, saved, "", unix.MS_BIND, ""))
			mounted = true
		}

		Throw(os.Symlink(filepath.Join(saved, filepath.Base(target)), filepath.Join(shadow, entry.Name())))
	}
}

func markOpaque(p string) {
	Throw(os.MkdirAll(p, 0755))
	Throw(unix.Setxattr(p, "user.overlay.opaque", []byte("y"), 0))
}

func fetchDeps(store *storeClient, cwd string, ins []string) {
	for i, in := range ins {
		uid := parseUIDFromStorePath(in)
		arch := fmt.Sprintf("%s/dep.%d.tar.zst", cwd, i)

		fmt.Fprintf(os.Stderr, "molot exec: fetch %s -> %s\n", uid, in)

		f := Throw2(os.Create(arch))
		defer f.Close()
		store.get(context.Background(), uid, f)
		Throw2(f.Seek(0, io.SeekStart))
		extractArchive(f, in)
		Throw(f.Close())

		Throw(os.Remove(arch))
	}
}

// exec.Command resolves a bare name against the worker's PATH before
// cmd.Env is set. IX supplies its own sh and other tools in the inputs.
func buildCommand(c Cmd) *exec.Cmd {
	name := c.Args[0]
	path, havePath := c.Env["PATH"]

	if strings.ContainsRune(name, '/') || !havePath {
		return exec.Command(name, c.Args[1:]...)
	}

	var failure error

	for _, dir := range filepath.SplitList(path) {
		if dir == "" {
			dir = "."
		}

		p, err := exec.LookPath(dir + "/" + name)

		if err == nil {
			return &exec.Cmd{Path: p, Args: c.Args}
		}

		if failure == nil && !errors.Is(err, unix.ENOENT) && !errors.Is(err, unix.ENOTDIR) {
			failure = err
		}
	}

	Throw(failure)
	Throw(&exec.Error{Name: name, Err: exec.ErrNotFound})

	return nil
}

// runCmds returns the first failing script's exit code. Spawn failures
// are classified separately by runFailureExitCode.
func runCmds(t ExecTask) int {
	makeThrs := os.Getenv("MOLOT_CPUS")

	for i, c := range t.Cmds {
		if len(c.Args) == 0 || c.Args[0] == "" {
			fmt.Fprintf(os.Stderr, "molot exec: cmd %d: empty args\n", i)

			return 1
		}

		fmt.Fprintf(os.Stderr, "molot exec: cmd %d/%d %v\n", i+1, len(t.Cmds), c.Args)

		env := []string{
			"IX_RANDOM=" + ixRandom(),
			"make_thrs=" + makeThrs,
		}

		for k, v := range c.Env {
			env = append(env, k+"="+v)
		}

		cmd := buildCommand(c)

		if !t.Net {
			// Equivalent to unshare -rn. The overlay may hide the
			// worker's /bin/unshare while building BusyBox itself.
			cmd.SysProcAttr = &syscall.SysProcAttr{
				Cloneflags:  unix.CLONE_NEWUSER | unix.CLONE_NEWNET,
				UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
				GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
			}
		}

		cmd.Env = env
		cmd.Stdin = strings.NewReader(c.Stdin)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		err := cmd.Run()

		if err == nil {
			continue
		}

		var ee *exec.ExitError

		if errors.As(err, &ee) {
			return ee.ExitCode()
		}

		Throw(err)
	}

	return 0
}

func ixRandom() string {
	var b [4]byte
	Throw2(rand.Read(b[:]))

	return strconv.FormatUint(uint64(binary.LittleEndian.Uint32(b[:])), 10)
}

func sha256File(path string) string {
	f := Throw2(os.Open(path))
	defer f.Close()

	h := sha256.New()
	Throw2(io.Copy(h, f))

	return hex.EncodeToString(h.Sum(nil))
}

func verifyPredict(t ExecTask) {
	for _, p := range t.Predict {
		actual := sha256File(p.Path)

		if actual != p.Sum {
			ThrowFmt("predict mismatch: %s expected=%s actual=%s", p.Path, p.Sum, actual)
		}
	}
}

func pushOutput(store *storeClient, cwd string, t ExecTask) {
	out := cwd + "/out.tar.zst"

	f := Throw2(os.Create(out))
	defer f.Close()
	createArchive(f, t.OutDir)
	Throw2(f.Seek(0, io.SeekStart))

	store.put(context.Background(), t.UID, f)
}
