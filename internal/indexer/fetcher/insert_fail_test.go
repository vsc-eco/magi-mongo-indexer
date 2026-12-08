package fetcher

// INDEXER-INSERT-FAIL-LOST-1 (PER-REPO 57): a typed insert that failed was
// logged and the cursor moved past it, so the event was lost for good while
// indexer_health said ok. Real fetcher (processContract), real MongoDB, real
// Postgres 15, the real DEX pool mapping. The refusal is a CHECK constraint
// on the fee table (an operator-side problem that is later fixed), so the
// same event becomes storable again.

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

const (
	failPool = "vsc1FailPoolA"
	failTx1  = "aaaa000000000000000000000000000000000001"
	failTx2  = "aaaa000000000000000000000000000000000002"
)

func failSetup(t *testing.T) (*sql.DB, *mongo.Database) {
	t.Helper()
	db := pgTestDB(t)
	mdb := mongoTestDB(t)
	m, err := mapper.LoadMappings("../../config/events/dex_pool_mappings.yaml")
	if err != nil {
		t.Fatal(err)
	}
	mapper.UpdateState(m, &types.ViewsFile{})
	if err := datalayer.EnsureTables(db, m); err != nil {
		t.Fatal(err)
	}
	if err := mapper.EnsureDiscoveredContractsTable(db); err != nil {
		t.Fatal(err)
	}
	if _, err := mapper.RegisterDiscoveredContract(db, failPool, "pool_init", 1); err != nil {
		t.Fatal(err)
	}
	// Output 1 (block 100): a good fee, the fee the table will refuse (lp=7), a swap.
	// Output 2 (block 101): a good fee.
	if _, err := mdb.Collection("contract_state").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "out-1", "block_height": int64(100), "contract_id": failPool, "inputs": bson.A{failTx1},
			"results": bson.A{bson.M{"ok": true, "logs": bson.A{"fee|t=2|m=1|lp=1", "fee|t=9|m=2|lp=7", "swap|in=hive|out=hbd|ai=10|ao=9|to=hive:x"}}}},
		bson.M{"id": "out-2", "block_height": int64(101), "contract_id": failPool, "inputs": bson.A{failTx2},
			"results": bson.A{bson.M{"ok": true, "logs": bson.A{"fee|t=4|m=2|lp=2"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	return db, mdb
}

func feeRows(t *testing.T, db *sql.DB, lp int) int {
	t.Helper()
	return dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_contract_id = $1 AND lp_fee = $2`, failPool, lp)
}

func mustExec(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatal(err)
	}
}

// The refused event is in its table once the cause is fixed: after more
// polls and after a restart. Before the fix it was gone for good.
func TestInsertFail_RefusedEventIsStoredOnceTheCauseIsFixed(t *testing.T) {
	db, mdb := failSetup(t)
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events ADD CONSTRAINT refuse_lp7 CHECK (lp_fee <> 7)`)
	last := map[string]uint64{}
	pollOnce(t, db, mdb, last)
	if feeRows(t, db, 1) != 1 || feeRows(t, db, 2) != 1 {
		t.Fatalf("poll 1: good fees lp=1 %d lp=2 %d, want 1 and 1 (the indexer must go on past a refused event)", feeRows(t, db, 1), feeRows(t, db, 2))
	}
	if n := feeRows(t, db, 7); n != 0 {
		t.Fatalf("poll 1: refused fee stored %d times, the CHECK should refuse it", n)
	}
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events DROP CONSTRAINT refuse_lp7`) // the cause is fixed
	pollOnce(t, db, mdb, last)
	pollOnce(t, db, mdb, last)
	restarted := map[string]uint64{}
	if h := datalayer.GetLastIndexedBlock(db, failPool); h > 0 {
		restarted[failPool] = uint64(h)
	}
	pollOnce(t, db, mdb, restarted)
	got := feeRows(t, db, 7)
	t.Logf("after the fix, 2 polls and a restart: refused fee rows %d, cursor %d", got, restarted[failPool])
	if got != 1 {
		t.Fatalf("the refused fee is lost: %d rows, want 1", got)
	}
	if feeRows(t, db, 1) != 1 || feeRows(t, db, 2) != 1 {
		t.Fatalf("good fees changed: lp=1 %d lp=2 %d", feeRows(t, db, 1), feeRows(t, db, 2))
	}
}

func healthOf(t *testing.T, db *sql.DB) (string, int) {
	t.Helper()
	var status string
	var n int
	if err := db.QueryRow(`SELECT status, (SELECT COUNT(*) FROM indexer_dead_letters) FROM indexer_health`).Scan(&status, &n); err != nil {
		t.Fatal(err)
	}
	return status, n
}

// While an event waits, health says degraded with the count; once it is
// stored, ok again.
func TestInsertFail_HealthDegradedWhileAnEventWaits(t *testing.T) {
	db, mdb := failSetup(t)
	if err := datalayer.EnsureHealthView(db); err != nil {
		t.Fatal(err)
	}
	beat := func() { datalayer.RecordPoll(db, 1, time.Now().UTC().Format("2006-01-02T15:04:05")) }
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events ADD CONSTRAINT refuse_lp7 CHECK (lp_fee <> 7)`)
	last := map[string]uint64{}
	pollOnce(t, db, mdb, last)
	beat()
	st, n := healthOf(t, db)
	t.Logf("refused: status %s, dead_letters %d", st, n)
	if st != "degraded" || n != 1 {
		t.Fatalf("status %s dead_letters %d, want degraded 1", st, n)
	}
	var kind, target string
	var attempts int
	if err := db.QueryRow(`SELECT kind, target, attempts FROM indexer_dead_letters`).Scan(&kind, &target, &attempts); err != nil {
		t.Fatal(err)
	}
	if kind != datalayer.DeadTyped || target != "dex_pool_fee_events" || attempts < 2 {
		t.Fatalf("kept event %s %s attempts %d, want typed dex_pool_fee_events attempts>=2 (kept, then retried)", kind, target, attempts)
	}
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events DROP CONSTRAINT refuse_lp7`)
	pollOnce(t, db, mdb, last)
	beat()
	st, n = healthOf(t, db)
	t.Logf("fixed: status %s, dead_letters %d", st, n)
	if st != "ok" || n != 0 || feeRows(t, db, 7) != 1 {
		t.Fatalf("status %s dead_letters %d lp7 rows %d, want ok 0 1", st, n, feeRows(t, db, 7))
	}
}

// The event cannot even be kept (the dead-letter write fails too, as when
// the database is down): the cursor stays below the output and nothing after
// it is read; once writes work, the same output is read again.
func TestInsertFail_CursorHeldWhenTheEventCannotBeKept(t *testing.T) {
	db, mdb := failSetup(t)
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events ADD CONSTRAINT refuse_lp7 CHECK (lp_fee <> 7)`)
	mustExec(t, db, `ALTER TABLE indexer_dead_letters RENAME TO indexer_dead_letters_off`)
	last := map[string]uint64{}
	if err := pollOnce(t, db, mdb, last); err == nil {
		t.Fatal("processContract returned no error for an event it could not store or keep")
	}
	t.Logf("held: cursor %d, lp=2 rows %d", last[failPool], feeRows(t, db, 2))
	if last[failPool] >= 100 {
		t.Fatalf("cursor moved to %d, past the output whose event was neither stored nor kept", last[failPool])
	}
	if feeRows(t, db, 2) != 0 {
		t.Fatal("the next output was read past an event that was neither stored nor kept")
	}
	mustExec(t, db, `ALTER TABLE indexer_dead_letters_off RENAME TO indexer_dead_letters`)
	if err := pollOnce(t, db, mdb, last); err != nil {
		t.Fatalf("poll after recovery: %v", err)
	}
	if last[failPool] != 101 || feeRows(t, db, 2) != 1 {
		t.Fatalf("after recovery: cursor %d lp=2 rows %d, want 101 and 1", last[failPool], feeRows(t, db, 2))
	}
	if n := dedupCount(t, db, `SELECT COUNT(*) FROM indexer_dead_letters`); n != 1 {
		t.Fatalf("%d kept events, want 1 (the refused fee)", n)
	}
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events DROP CONSTRAINT refuse_lp7`)
	pollOnce(t, db, mdb, last)
	if feeRows(t, db, 7) != 1 || feeRows(t, db, 1) != 1 {
		t.Fatalf("end: lp=7 %d lp=1 %d, want 1 and 1", feeRows(t, db, 7), feeRows(t, db, 1))
	}
}

// A log Postgres refuses as text (a NUL byte, anyone can log one from their
// own contract) is kept byte for byte and never stops the indexer.
func TestInsertFail_NulLogIsKeptAndDoesNotStopTheIndexer(t *testing.T) {
	db, mdb := failSetup(t)
	bad := "swap|in=hive|out=hbd|ai=10|ao=9|to=hive:x\x00y"
	if _, err := mdb.Collection("contract_state").InsertOne(context.Background(),
		bson.M{"id": "out-0", "block_height": int64(99), "contract_id": failPool, "inputs": bson.A{"aaaa000000000000000000000000000000000000"},
			"results": bson.A{bson.M{"ok": true, "logs": bson.A{bad}}}}); err != nil {
		t.Fatal(err)
	}
	last := map[string]uint64{}
	pollOnce(t, db, mdb, last)
	pollOnce(t, db, mdb, last)
	var kept []byte
	var attempts int
	if err := db.QueryRow(`SELECT log, attempts FROM indexer_dead_letters WHERE kind = 'raw'`).Scan(&kept, &attempts); err != nil {
		t.Fatalf("NUL log not kept: %v", err)
	}
	t.Logf("cursor %d, kept raw log %q attempts %d, lp=2 rows %d", last[failPool], kept, attempts, feeRows(t, db, 2))
	if string(kept) != bad {
		t.Fatalf("kept %q, want the log byte for byte", kept)
	}
	if last[failPool] != 101 || feeRows(t, db, 2) != 1 {
		t.Fatalf("cursor %d lp=2 rows %d: the indexer stopped on the NUL log", last[failPool], feeRows(t, db, 2))
	}
}
