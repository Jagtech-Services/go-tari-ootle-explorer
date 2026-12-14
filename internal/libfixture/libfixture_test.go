package libfixture

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// errFatal stops a run of the recording TB, as t.Fatalf stops a test.
var errFatal = errors.New("fatal")

// recordingTB records failures instead of failing the test running it.
type recordingTB struct {
	testing.TB
	failures []string
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	panic(errFatal)
}

// failures runs check against a recording TB and returns what it reported.
func failures(t *testing.T, check func(testing.TB)) (got []string) {
	t.Helper()
	r := &recordingTB{TB: t}
	defer func() {
		if p := recover(); p != nil && p != errFatal {
			panic(p)
		}
		got = r.failures
	}()
	check(r)
	return r.failures
}

// libInfo is a library fixture every test here copies.
func libInfo(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(Dir(t), "ootle", "indexer", "testdata", "info.json"))
	if err != nil {
		t.Fatalf("read the library's info.json: %v", err)
	}
	return b
}

func writeFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCheckCopies_PassesForAnExactCopy(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "info.json"), libInfo(t))
	writeFile(t, filepath.Join(dir, "README"), []byte("not a fixture\n"))

	if got := failures(t, func(tb testing.TB) { CheckCopies(tb, dir, "ootle/indexer/testdata") }); len(got) != 0 {
		t.Errorf("CheckCopies reported %q, want nothing for an exact copy", got)
	}
}

func TestCheckCopies_FailsForAChangedCopy(t *testing.T) {
	dir := t.TempDir()
	changed := append(libInfo(t), '\n')
	writeFile(t, filepath.Join(dir, "info.json"), changed)

	got := failures(t, func(tb testing.TB) { CheckCopies(tb, dir, "ootle/indexer/testdata") })
	if len(got) != 1 || !strings.Contains(got[0], "info.json differs") {
		t.Errorf("CheckCopies reported %q, want one failure saying info.json differs", got)
	}
}

func TestCheckCopies_FailsForAFileTheLibraryLacks(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "no_such_fixture.json"), []byte("{}"))

	got := failures(t, func(tb testing.TB) { CheckCopies(tb, dir, "ootle/indexer/testdata") })
	if len(got) != 1 || !strings.Contains(got[0], "no counterpart") {
		t.Errorf("CheckCopies reported %q, want one failure saying the library has no such file", got)
	}
}

func TestCheckCopies_FailsWithNothingToCheck(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "README"), []byte("only a README\n"))

	got := failures(t, func(tb testing.TB) { CheckCopies(tb, dir, "ootle/indexer/testdata") })
	if len(got) != 1 || !strings.Contains(got[0], "no fixture") {
		t.Errorf("CheckCopies reported %q, want one failure saying there is nothing to check", got)
	}
}
