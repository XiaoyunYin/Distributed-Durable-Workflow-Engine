package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestDockerStopRestartUseTimeout(t *testing.T) {
	root := filepath.Join("..", "..")
	for _, name := range []string{"cmd/j7-media", "scripts/j7_hosted.sh", "deploy/j7"} {
		err := filepath.WalkDir(filepath.Join(root, name), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if deprecatedDockerTimeout(t, path, string(src)) {
				t.Errorf("%s uses deprecated Docker stop/restart --time; use --timeout", path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestDockerTimeoutGuardRecognizesDeprecatedArgv(t *testing.T) {
	for _, tc := range []struct {
		name, path, src string
		deprecated      bool
	}{
		{"original", "kafka_lifecycle.go", `package main; func f() { out, err := d.command(ctx, "container", "stop", "--time=10", c.SourceID) }`, true},
		{"goSeparate", "reopen.go", `package main; var argv = [][]string{{"container", "restart", "--time", "10", id}}`, true},
		{"goTimeout", "cleanup.go", `package main; func f() { d.docker(ctx, "container", "stop", "--timeout=5", id) }`, false},
		{"shellSeparate", "controller", `stage_command cleanup docker --host=unix:///var/run/docker.sock container restart --time 10 "$id"`, true},
		{"shellEquals", "j7_hosted.sh", "docker stop \\\n  '--time=10' \"$id\"", true},
		{"shellTimeout", "controller", `docker container stop --timeout=10 "$id"`, false},
		{"nonDocker", "controller", `fixtures restart --time 10`, false},
		{"argvJSON", "example.json", `["docker", "container", "restart", "--time=10", "id"]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := deprecatedDockerTimeout(t, tc.path, tc.src); got != tc.deprecated {
				t.Fatalf("deprecatedDockerTimeout = %v, want %v", got, tc.deprecated)
			}
		})
	}
}

var deprecatedShellDockerTimeout = regexp.MustCompile(`(?m)(?:^|[\s($/;&|])docker(?:\.exe)?[ \t]+(?:[^ \t\n;|&]+[ \t]+)*(?:stop|restart)[ \t]+(?:[^ \t\n;|&]+[ \t]+)*--time(?:=|[ \t\n;|&)]|$)`)

func deprecatedDockerTimeout(t *testing.T, path, src string) bool {
	t.Helper()
	if filepath.Ext(path) != ".go" {
		// Cover literal shell argv (including continued lines) and JSON argv.
		src = strings.NewReplacer("\r\n", "\n", "\\\n", " ", `"`, "", "'", "", ",", " ", "[", " ").Replace(src)
		return deprecatedShellDockerTimeout.MatchString(src)
	}

	file, err := parser.ParseFile(token.NewFileSet(), path, src, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	ast.Inspect(file, func(node ast.Node) bool {
		var args []ast.Expr
		switch node := node.(type) {
		case *ast.CallExpr:
			args = node.Args
		case *ast.CompositeLit:
			args = node.Elts
		}
		// Docker wrappers in Go omit the executable from their argv.
		stopOrRestart := false
		for _, arg := range args {
			literal, ok := arg.(*ast.BasicLit)
			if !ok || literal.Kind != token.STRING {
				continue
			}
			value, _ := strconv.Unquote(literal.Value)
			if value == "stop" || value == "restart" {
				stopOrRestart = true
			}
			if stopOrRestart && (value == "--time" || strings.HasPrefix(value, "--time=")) {
				found = true
				return false
			}
		}
		return !found
	})
	return found
}
