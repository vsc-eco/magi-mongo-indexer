package fetcher

// Cross-review test gaps for INDEXER-DEDUP-CROSS-CONTRACT-1 (row 26, R26-N1)
// and INDEXER-INSERT-FAIL-LOST-1 (row 27, R27-N1). Each test fails on one
// change the earlier tests let through. Real fetcher, real MongoDB, real
// Postgres 15, the real DEX pool mapping.

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/bson"
)

// R26-N1: identical logs are counted per output, so the same output stored
// twice in MongoDB (a re-stored document) gives the same keys and adds no
// row. Counting across the whole poll would key the copy's logs as new
// occurrences and store them again.
func TestDedupKey_ReStoredOutputAddsNoRow(t *testing.T) {
	db, mdb := dedupSetup(t)
	again := bson.M{"id": "out-" + dedupPoolA, "block_height": int64(105629730), "contract_id": dedupPoolA,
		"inputs": bson.A{dedupTx}, "results": bson.A{bson.M{"ok": true, "logs": bson.A{
			dedupFee, "swap|in=hive|out=hbd|ai=2000|ao=113|to=contract:router", dedupFee}}}}
	if _, err := mdb.Collection("contract_state").InsertOne(context.Background(), again); err != nil {
		t.Fatal(err)
	}
	dedupRun(t, db, mdb)
	fees := dedupCount(t, db, `SELECT COUNT(*) FROM dex_pool_fee_events WHERE indexer_tx_hash = $1`, dedupTx)
	raw := dedupCount(t, db, `SELECT COUNT(*) FROM contract_logs WHERE tx_hash = $1 AND log = $2`, dedupTx, dedupFee)
	t.Logf("pool A's output stored twice: fee rows %d, raw fee logs %d", fees, raw)
	if fees != 3 || raw != 3 {
		t.Fatalf("fee rows %d raw %d, want 3 and 3: the re-stored output was counted as new events", fees, raw)
	}
}

// R27-N1 (a): kept events are retried the longest-waiting first, so one that
// can be stored again is reached even behind more than a poll's batch of
// events that keep failing. Retrying by id alone would retry the same first
// batch every poll and never reach it.
func TestInsertFail_AStorableEventIsNotStarvedByOnesThatKeepFailing(t *testing.T) {
	db, _ := failSetup(t)
	if err := datalayer.EnsureHealthView(db); err != nil {
		t.Fatal(err)
	}
	cause := errors.New("refused")
	poison := 240 // more than two batches of deadLetterBatch (100)
	for i := 0; i < poison; i++ {
		ev := types.LogEvent{BlockHeight: 90, TxHash: failTx1, OutputHash: "out-0", ContractAddress: failPool,
			Log: fmt.Sprintf("nomapping|i=%d", i), Timestamp: "2026-12-08T00:00:00Z"}
		if err := datalayer.DeadLetter(db, datalayer.DeadTyped, "dex_pool_fee_events", ev, cause); err != nil {
			t.Fatal(err)
		}
	}
	good := types.LogEvent{BlockHeight: 91, TxHash: failTx2, OutputHash: "out-9", ContractAddress: failPool,
		Log: "fee|t=9|m=2|lp=7", Timestamp: "2026-12-08T00:00:00Z"}
	if err := datalayer.DeadLetter(db, datalayer.DeadTyped, "dex_pool_fee_events", good, cause); err != nil {
		t.Fatal(err)
	}
	polls := 0
	for polls < 3 && feeRows(t, db, 7) == 0 {
		ReplayDeadLetters(db)
		polls++
	}
	left := dedupCount(t, db, `SELECT COUNT(*) FROM indexer_dead_letters`)
	t.Logf("after %d polls: storable event rows %d, kept events left %d", polls, feeRows(t, db, 7), left)
	if feeRows(t, db, 7) != 1 {
		t.Fatalf("the storable event was not reached in %d polls behind %d that keep failing", polls, poison)
	}
	if left != poison {
		t.Fatalf("%d kept events left, want the %d that keep failing", left, poison)
	}
}

// R27-N1 (b): when an event can be neither stored nor kept, the cursor is
// held below the block of its output even when an earlier output of the same
// block was read first. A cursor left at that block would skip the output on
// the next poll (the fetch reads block_height > cursor) and lose the event.
func TestInsertFail_CursorHeldBelowTheBlockWhenAnEarlierOutputOfItWasRead(t *testing.T) {
	db, mdb := failSetup(t)
	if _, err := mdb.Collection("contract_state").DeleteMany(context.Background(), bson.M{}); err != nil {
		t.Fatal(err)
	}
	if _, err := mdb.Collection("contract_state").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "out-a", "block_height": int64(100), "contract_id": failPool, "inputs": bson.A{failTx1},
			"results": bson.A{bson.M{"ok": true, "logs": bson.A{"fee|t=2|m=1|lp=1"}}}},
		bson.M{"id": "out-b", "block_height": int64(100), "contract_id": failPool, "inputs": bson.A{failTx2},
			"results": bson.A{bson.M{"ok": true, "logs": bson.A{"fee|t=9|m=2|lp=7"}}}},
		bson.M{"id": "out-c", "block_height": int64(101), "contract_id": failPool, "inputs": bson.A{"aaaa000000000000000000000000000000000003"},
			"results": bson.A{bson.M{"ok": true, "logs": bson.A{"fee|t=4|m=2|lp=2"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events ADD CONSTRAINT refuse_lp7 CHECK (lp_fee <> 7)`)
	mustExec(t, db, `ALTER TABLE indexer_dead_letters RENAME TO indexer_dead_letters_off`)
	last := map[string]uint64{}
	if err := pollOnce(t, db, mdb, last); err == nil {
		t.Fatal("processContract returned no error for an event it could not store or keep")
	}
	t.Logf("held: cursor %d, lp=1 rows %d, lp=2 rows %d", last[failPool], feeRows(t, db, 1), feeRows(t, db, 2))
	if last[failPool] >= 100 {
		t.Fatalf("cursor at %d: the output at block 100 whose event was neither stored nor kept would be skipped", last[failPool])
	}
	mustExec(t, db, `ALTER TABLE indexer_dead_letters_off RENAME TO indexer_dead_letters`)
	mustExec(t, db, `ALTER TABLE dex_pool_fee_events DROP CONSTRAINT refuse_lp7`)
	if err := pollOnce(t, db, mdb, last); err != nil {
		t.Fatalf("poll after recovery: %v", err)
	}
	if feeRows(t, db, 7) != 1 || feeRows(t, db, 1) != 1 || feeRows(t, db, 2) != 1 || last[failPool] != 101 {
		t.Fatalf("after recovery: lp=7 %d lp=1 %d lp=2 %d cursor %d, want 1 1 1 and 101",
			feeRows(t, db, 7), feeRows(t, db, 1), feeRows(t, db, 2), last[failPool])
	}
}
