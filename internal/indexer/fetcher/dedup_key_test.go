package fetcher

// INDEXER-DEDUP-CROSS-CONTRACT-1 (PER-REPO 56): a typed row's key was
// sha256("block:tx:log"), so identical logs in one tx collapsed into one row.
// Live: tx 90b72524, a 2-hop route where both pools logged "fee|t=2|m=1|lp=1";
// the BTC/HBD pool's fee row was dropped. These tests run the real fetcher
// (processContract) on a real MongoDB and a real Postgres with the real DEX
// pool mapping.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	dedupPoolA = "vsc1DedupPoolA"
	dedupPoolB = "vsc1DedupPoolB"
	dedupTx    = "90b725246e7f3915ad90190e59713a0b29b7e95c"
	dedupFee   = "fee|t=2|m=1|lp=1"
)

// pgTestDB opens a fresh database on the test Postgres (IDX_TEST_PG, default
// a local postgres:15 on 55432) and drops it at the end.
func pgTestDB(t *testing.T) *sql.DB {
	t.Helper()
	admin := os.Getenv("IDX_TEST_PG")
	if admin == "" {
		admin = "postgres://postgres:pg@127.0.0.1:55432/idx?sslmode=disable"
	}
	adb, err := sql.Open("postgres", admin)
	if err != nil {
		t.Skipf("no test postgres: %v", err)
	}
	if err := adb.Ping(); err != nil {
		adb.Close()
		t.Skipf("no test postgres: %v", err)
	}
	name := fmt.Sprintf("idx_dedup_%d", time.Now().UnixNano())
	if _, err := adb.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("postgres", fmt.Sprintf("postgres://postgres:pg@127.0.0.1:55432/%s?sslmode=disable", name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		adb.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)")
		adb.Close()
	})
	return db
}

func mongoTestDB(t *testing.T) *mongo.Database {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
	if err != nil {
		t.Skipf("no test mongo: %v", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		t.Skipf("no test mongo: %v", err)
	}
	d := client.Database(fmt.Sprintf("idx_dedup_%d", time.Now().UnixNano()))
	t.Cleanup(func() {
		d.Drop(context.Background())
		client.Disconnect(context.Background())
	})
	return d
}

// dedupSetup loads the real DEX pool mapping, registers two pools and stores
// the live tx's shape: pool A logs the fee line twice in the tx (the same
// contract twice), pool B logs it once.
func dedupSetup(t *testing.T) (*sql.DB, *mongo.Database) {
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
	for _, p := range []string{dedupPoolA, dedupPoolB} {
		if _, err := mapper.RegisterDiscoveredContract(db, p, "pool_init", 1); err != nil {
			t.Fatal(err)
		}
	}
	doc := func(pool string, logs ...string) bson.M {
		return bson.M{"id": "out-" + pool, "block_height": int64(105629730), "contract_id": pool,
			"inputs": bson.A{dedupTx}, "results": bson.A{bson.M{"ok": true, "logs": logs}}}
	}
	if _, err := mdb.Collection("contract_state").InsertMany(context.Background(), []interface{}{
		doc(dedupPoolA, dedupFee, "swap|in=hive|out=hbd|ai=2000|ao=113|to=contract:router", dedupFee),
		doc(dedupPoolB, dedupFee, "swap|in=hbd|out=btc|ai=113|ao=145|to=hive:sm-silva"),
	}); err != nil {
		t.Fatal(err)
	}
	return db, mdb
}

func dedupRun(t *testing.T, db *sql.DB, mdb *mongo.Database) {
	t.Helper()
	other := mdb.Collection("other")
	for _, p := range []string{dedupPoolA, dedupPoolB} {
		last := map[string]uint64{} // a re-read starts from 0, as a restart or rollback does
		if err := processContract(context.Background(), db, mdb.Collection("contract_state"), other, other, other,
			types.ContractMapping{Address: p}, last); err != nil {
			t.Fatal(err)
		}
	}
}

func dedupCount(t *testing.T, db *sql.DB, q string, args ...interface{}) int {
	t.Helper()
	var n int
	if err := db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Three fee events (A twice, B once) are three fee rows, and reading the same
// outputs again adds nothing.
func TestDedupKey_IdenticalLogsAreSeparateRows(t *testing.T) {
	db, mdb := dedupSetup(t)
	for pass := 1; pass <= 2; pass++ {
		dedupRun(t, db, mdb)
		fees := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1`, dedupTx)
		perPool := dedupCount(t, db, `SELECT COUNT(DISTINCT indexer_contract_id) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1`, dedupTx)
		raw := dedupCount(t, db, `SELECT COUNT(*) FROM contract_logs WHERE tx_hash = $1 AND log = $2`, dedupTx, dedupFee)
		t.Logf("pass %d: fee rows %d (pools %d), raw fee logs %d", pass, fees, perPool, raw)
		if fees != 3 || perPool != 2 {
			t.Fatalf("pass %d: %d fee rows from %d pools, want 3 from 2 (identical logs were merged)", pass, fees, perPool)
		}
		if raw != 3 {
			t.Fatalf("pass %d: %d raw fee logs, want 3", pass, raw)
		}
	}
}

func legacyKey(h uint64, tx, log string) string {
	s := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%s", h, tx, log)))
	return hex.EncodeToString(s[:])
}

// A database the old binary wrote: pool A's fee row under the old key, pool
// B's fee row lost, both raw logs kept. After the upgrade a re-read must not
// add a second copy of A's row (the rekey), and the start-up replay restores
// B's row.
func TestDedupKey_UpgradeKeepsOldRowsAndRestoresTheLostOne(t *testing.T) {
	db, mdb := dedupSetup(t)
	const h = uint64(105629730)
	// What the old binary left (it never set indexer_key_v, so it is 1).
	if _, err := db.Exec(`INSERT INTO dex_pool_fee_events
		(indexer_block_height, indexer_tx_hash, indexer_log_hash, indexer_contract_id, indexer_key_v, total_fee, magi_fee, lp_fee)
		VALUES ($1, $2, $3, $4, 1, 2, 1, 1)`, h, dedupTx, legacyKey(h, dedupTx, dedupFee), dedupPoolA); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{dedupPoolA, dedupPoolB} {
		if _, err := db.Exec(`INSERT INTO contract_logs (block_height, tx_hash, contract_address, log, ts) VALUES ($1, $2, $3, $4, NOW())`,
			h, dedupTx, p, dedupFee); err != nil {
			t.Fatal(err)
		}
	}
	// Upgrade start: schema step, then the replay.
	m := mapper.GetMappings()
	if err := datalayer.EnsureTables(db, m); err != nil {
		t.Fatal(err)
	}
	if err := ReplayCollapsedLogs(db); err != nil {
		t.Fatal(err)
	}
	if n := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1`, dedupTx); n != 2 {
		t.Fatalf("after the replay: %d fee rows, want 2 (A's old row and B's restored row)", n)
	}
	// A second start changes nothing (the rekey runs once per row).
	if err := datalayer.EnsureTables(db, m); err != nil {
		t.Fatal(err)
	}
	if err := ReplayCollapsedLogs(db); err != nil {
		t.Fatal(err)
	}
	// Now the poller reads the same outputs again (restart overlap).
	dedupRun(t, db, mdb)
	fees := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1`, dedupTx)
	a := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1 AND indexer_contract_id = $2`, dedupTx, dedupPoolA)
	legacyLeft := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_key_v = 1`)
	t.Logf("after the re-read: fee rows %d (pool A %d), rows on the old key %d", fees, a, legacyLeft)
	if fees != 3 || a != 2 {
		t.Fatalf("after the re-read: %d fee rows (pool A %d), want 3 (A 2): an old row was read in a second time", fees, a)
	}
	if legacyLeft != 0 {
		t.Fatalf("%d row(s) still on the old key", legacyLeft)
	}
}

// Upgrade, roll back, upgrade again: the old binary read pool A's output
// again and wrote an old-key copy of a row that is already on the new key.
// The next start must still come up, with one row for that event.
func TestDedupKey_RollbackCopyDoesNotStopTheStart(t *testing.T) {
	db, mdb := dedupSetup(t)
	const h = uint64(105629730)
	dedupRun(t, db, mdb) // the new binary indexed the tx (3 fee rows)
	if _, err := db.Exec(`INSERT INTO dex_pool_fee_events
		(indexer_block_height, indexer_tx_hash, indexer_log_hash, indexer_contract_id, indexer_key_v, total_fee, magi_fee, lp_fee)
		VALUES ($1, $2, $3, $4, 1, 2, 1, 1)`, h, dedupTx, legacyKey(h, dedupTx, dedupFee), dedupPoolA); err != nil {
		t.Fatal(err)
	}
	if err := datalayer.EnsureTables(db, mapper.GetMappings()); err != nil {
		t.Fatalf("start after a rollback copy failed: %v", err)
	}
	if n := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1`, dedupTx); n != 3 {
		t.Fatalf("%d fee rows, want 3 (the old-key copy dropped)", n)
	}
}
