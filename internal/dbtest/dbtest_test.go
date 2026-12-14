package dbtest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCheckTestDatabase(t *testing.T) {
	for _, name := range []string{
		"tari_ootle_explorer", // the binaries' default (config.DefaultPostgresDSN)
		"postgres",
		"explorer",
		"",
		"TEST", // the marker is "test", as written
	} {
		if err := checkTestDatabase(name); err == nil {
			t.Errorf("checkTestDatabase(%q) = nil, want a refusal", name)
		}
	}
	for _, name := range []string{"x_test", "test", "explorer_fixb_test", "tari_ootle_explorer_test", "testing"} {
		if err := checkTestDatabase(name); err != nil {
			t.Errorf("checkTestDatabase(%q) = %v, want nil", name, err)
		}
	}
}

// fakeConn answers current_database() with name, and records every Exec.
type fakeConn struct {
	name    string
	nameErr error
	execs   []string
}

type fakeRow struct {
	name string
	err  error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*string) = r.name
	return nil
}

func (c *fakeConn) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row {
	return fakeRow{name: c.name, err: c.nameErr}
}

func (c *fakeConn) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	c.execs = append(c.execs, sql)
	return pgconn.CommandTag{}, nil
}

func TestReset_RefusesADatabaseNotNamedForTests(t *testing.T) {
	c := &fakeConn{name: "tari_ootle_explorer"}
	err := reset(context.Background(), c)
	if err == nil {
		t.Fatal("reset of tari_ootle_explorer: want a refusal")
	}
	if !strings.Contains(err.Error(), "tari_ootle_explorer") {
		t.Errorf("error %q does not name the database", err)
	}
	if len(c.execs) != 0 {
		t.Errorf("reset sent %q to a database it refused", c.execs)
	}
}

func TestReset_ANameItCannotReadDropsNothing(t *testing.T) {
	c := &fakeConn{nameErr: errors.New("connection reset")}
	if err := reset(context.Background(), c); err == nil {
		t.Fatal("want an error when the database's name cannot be read")
	}
	if len(c.execs) != 0 {
		t.Errorf("reset sent %q without knowing the database", c.execs)
	}
}

func TestReset_DropsEveryTableOfATestDatabase(t *testing.T) {
	c := &fakeConn{name: "explorer_test"}
	if err := reset(context.Background(), c); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if len(c.execs) != 1 {
		t.Fatalf("reset sent %d statements, want 1", len(c.execs))
	}
	for _, table := range Tables() {
		if !strings.Contains(c.execs[0], table) {
			t.Errorf("%q does not drop %s", c.execs[0], table)
		}
	}
}
