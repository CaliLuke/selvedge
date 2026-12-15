//go:build integration

package selvedge

import (
	"testing"

	"github.com/CaliLuke/selvedge/backend/backendtest"

	"github.com/CaliLuke/selvedge/internal/testkit"
)

func TestPostgresContract(t *testing.T) {
	url, cleanup := testkit.PostgresDatabase(t)
	t.Cleanup(cleanup)
	runSQLContract(t, url)
}

func BenchmarkPostgresHistory(t *testing.B) {
	url, cleanup := testkit.PostgresDatabase(t)
	t.Cleanup(cleanup)
	backendtest.BenchmarkHistory(t, sqlOpener(url))
}
