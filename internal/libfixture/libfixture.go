// Package libfixture is for tests that use go-tari-grpc-lib's own test fixtures.
//
// A testdata/v057 directory in this repo holds byte-for-byte copies of fixtures
// that go-tari-grpc-lib checked against the tari-ootle Rust source (v0.57.0).
// Nothing in the library watches those copies, so each package that keeps some
// has a test calling CheckCopies, which fails once a copy no longer matches the
// library at the version go.mod pins: copy the fixtures again then, and review
// what changed.
//
// It is imported only by tests.
package libfixture

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// ModulePath is go-tari-grpc-lib's module path.
const ModulePath = "github.com/Jagtech-Services/go-tari-grpc-lib/v3"

// Dir returns the directory of the go-tari-grpc-lib module this repo builds
// against, as `go list -m -f {{.Dir}}` reports it. It fails t if that does not
// work: a check that cannot find the library must not pass.
func Dir(t testing.TB) string {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("libfixture: the go command is not on PATH, so the library's fixtures cannot be found: %v", err)
	}
	cmd := exec.Command(goTool, "list", "-m", "-f", "{{.Dir}}", ModulePath)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("libfixture: go list -m %s: %v: %s", ModulePath, err, strings.TrimSpace(stderr.String()))
	}
	dir := strings.TrimSpace(string(out))
	if dir == "" {
		t.Fatalf("libfixture: go list -m %s named no directory (the module is not downloaded)", ModulePath)
	}
	return dir
}

// CheckCopies fails t unless every file in localDir other than README has the
// same bytes as the file of the same name in the library directory libDir,
// given relative to the library's module root (for example
// "ootle/indexer/testdata"). It also fails t when localDir holds no fixture.
func CheckCopies(t testing.TB, localDir, libDir string) {
	t.Helper()
	entries, err := os.ReadDir(localDir)
	if err != nil {
		t.Fatalf("libfixture: %v", err)
	}
	root := Dir(t)
	checked := 0
	for _, e := range entries {
		if e.IsDir() || e.Name() == "README" {
			continue
		}
		checked++
		local, err := os.ReadFile(filepath.Join(localDir, e.Name()))
		if err != nil {
			t.Errorf("libfixture: %v", err)
			continue
		}
		lib, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(libDir), e.Name()))
		if err != nil {
			t.Errorf("libfixture: %s/%s has no counterpart in go-tari-grpc-lib's %s: %v", localDir, e.Name(), libDir, err)
			continue
		}
		if !bytes.Equal(local, lib) {
			t.Errorf("libfixture: %s/%s differs from go-tari-grpc-lib's %s/%s at the pinned version: "+
				"copy it again (see %s/README) and review what changed", localDir, e.Name(), libDir, e.Name(), localDir)
		}
	}
	if checked == 0 {
		t.Fatalf("libfixture: %s holds no fixture to check", localDir)
	}
}
