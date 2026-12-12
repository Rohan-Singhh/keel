package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

// runDemo is the one-command demo: build keeld, the SDK, the order app and
// the control room, then start the three nodes, the order app and its
// workers (pointed at all three nodes), and the lab server.
//
// Only -addr may leave 127.0.0.1: the nodes and the order app always stay
// on loopback, reached through keellab's /v1 and /shop proxies. -public is
// for a demo strangers can reach (see public.go and deploy/README.md).
func runDemo(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keellab demo", flag.ContinueOnError)
	root := fs.String("root", ".", "repository root")
	fresh := fs.Bool("fresh", false, "delete data/lab first, to start from an empty cluster")
	addr := fs.String("addr", "127.0.0.1:5173", "where keellab serves the control room, the lab API and the proxies")
	base := fs.Int("base-port", 7070, "n1 listens on 127.0.0.1 here, n2 and n3 on the next two ports")
	appPort := fs.Int("app-port", 3000, "the order app listens on 127.0.0.1 here")
	public := fs.Bool("public", false, "public mode: /v1 read-only, buttons rate limited, broken nodes mended after 60 s, load runs capped")
	if err := fs.Parse(args); err != nil {
		return err
	}
	r, err := filepath.Abs(*root)
	if err != nil {
		return err
	}
	f := labFlags{
		bin:    filepath.Join(r, "bin", exe("keeld")),
		data:   filepath.Join(r, "data", "lab"),
		addr:   *addr,
		dist:   filepath.Join(r, "dashboard", "dist"),
		shop:   fmt.Sprintf("http://127.0.0.1:%d", *appPort),
		base:   *base,
		public: *public,
	}
	ports := []string{f.addr, strings.TrimPrefix(f.shop, "http://")}
	for _, n := range specs(f.data, f.base) {
		ports = append(ports, n.Addr)
	}
	if err := checkPortsFree(ports...); err != nil {
		return err
	}
	if *fresh {
		if err := os.RemoveAll(f.data); err != nil {
			return err
		}
	}
	if err := build(ctx, r, out); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	node, err := exec.LookPath("node")
	if err != nil {
		return fmt.Errorf("node is needed for the order app: %w", err)
	}
	extra := func(sup *Supervisor, urls []string) (<-chan string, error) {
		env := []string{
			"KEEL_URLS=" + strings.Join(urls, ","),
			fmt.Sprintf("PORT=%d", *appPort),
			"DATA_DIR=" + filepath.Join(r, "data", "lab", "order-flow"),
		}
		if f.public {
			env = append(env, publicLoadEnv...)
		}
		app, err := sup.Spawn("app", node, []string{filepath.Join(r, "examples", "order-flow", "dist", "app.js")}, env, regexp.MustCompile(`listening on`))
		if err != nil {
			return nil, err
		}
		workers, err := sup.Spawn("workers", node, []string{filepath.Join(r, "examples", "order-flow", "dist", "workers.js")}, env, regexp.MustCompile(`workers running`))
		if err != nil {
			return nil, err
		}
		// The demo needs both: if one exits on its own, stop everything
		// (nodes may die and come back; that is the point of the lab).
		died := make(chan string, 2)
		for _, c := range []*child{app, workers} {
			go func() {
				<-c.exited
				died <- c.name
			}()
		}
		return died, nil
	}
	return serveLab(ctx, f, extra, out)
}

// runBuild is keellab build: only the demo's build step, so a deploy can
// build (and fail) before it starts the service.
func runBuild(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("keellab build", flag.ContinueOnError)
	root := fs.String("root", ".", "repository root")
	if err := fs.Parse(args); err != nil {
		return err
	}
	r, err := filepath.Abs(*root)
	if err != nil {
		return err
	}
	return build(ctx, r, out)
}

// build compiles everything the demo runs, each step's output shown.
func build(ctx context.Context, root string, out io.Writer) error {
	node, err := exec.LookPath("node")
	if err != nil {
		return fmt.Errorf("node is needed to build the SDK, the order app and the control room: %w", err)
	}
	tsc := filepath.Join(root, "node_modules", "typescript", "bin", "tsc")
	vite := filepath.Join(root, "node_modules", "vite", "bin", "vite.js")
	if _, err := os.Stat(tsc); err != nil {
		return fmt.Errorf("run npm install at the repository root first (%s is missing)", tsc)
	}
	steps := []struct {
		what, dir, bin string
		args           []string
	}{
		{"keeld", filepath.Join(root, "engine"), goBinary(), []string{"build", "-o", filepath.Join(root, "bin", exe("keeld")), "./cmd/keeld"}},
		{"the SDK", root, node, []string{tsc, "-p", "sdk-ts/tsconfig.build.json"}},
		{"the order app", root, node, []string{tsc, "-p", "examples/order-flow/tsconfig.build.json"}},
		{"the control room", filepath.Join(root, "dashboard"), node, []string{vite, "build", "--logLevel", "warn"}},
	}
	for _, s := range steps {
		fmt.Fprintf(out, "building %s…\n", s.what)
		cmd := exec.CommandContext(ctx, s.bin, s.args...)
		cmd.Dir, cmd.Stdout, cmd.Stderr = s.dir, out, out
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("building %s: %w", s.what, err)
		}
	}
	return nil
}

// goBinary is $GO, else go on PATH, else the go of the toolchain that built
// keellab when it still exists, else the default install (Program Files on
// Windows, /usr/local/go elsewhere), else plain "go". The fallbacks matter
// under systemd, whose PATH does not include /usr/local/go/bin.
func goBinary() string {
	if g := os.Getenv("GO"); g != "" {
		return g
	}
	if p, err := exec.LookPath("go"); err == nil {
		return p
	}
	if root := runtime.GOROOT(); root != "" {
		if g := filepath.Join(root, "bin", exe("go")); fileExists(g) {
			return g
		}
	}
	def := "/usr/local/go/bin/go"
	if runtime.GOOS == "windows" {
		def = "C:/Program Files/Go/bin/go.exe"
	}
	if fileExists(def) {
		return def
	}
	return "go"
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}
