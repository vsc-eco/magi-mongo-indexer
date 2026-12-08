package fetcher

import (
	"context"
	"database/sql"
	"testing"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/mongo"
)

// pollOnce runs what one poll does for the test pool: process it, then
// retry kept events.
func pollOnce(t *testing.T, db *sql.DB, mdb *mongo.Database, last map[string]uint64) error {
	t.Helper()
	other := mdb.Collection("other")
	err := processContract(context.Background(), db, mdb.Collection("contract_state"), other, other, other,
		types.ContractMapping{Address: failPool}, last)
	if err != nil {
		t.Logf("processContract: %v", err)
	}
	ReplayDeadLetters(db)
	return err
}
