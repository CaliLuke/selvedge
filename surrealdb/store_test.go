package surrealdb_test

import (
	"testing"

	"github.com/CaliLuke/selvedge/backend/backendtest"
	"github.com/CaliLuke/selvedge/surrealdb"
)

func TestContract(t *testing.T) { backendtest.Run(t, surrealdb.New(t.TempDir())) }

func BenchmarkSurrealHistory(t *testing.B) {
	backendtest.BenchmarkHistory(t, surrealdb.New(t.TempDir()))
}
