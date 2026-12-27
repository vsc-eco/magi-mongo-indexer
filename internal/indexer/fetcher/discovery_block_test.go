package fetcher

// The node writes the outputs of one block one at a time. A scan that runs in
// between sees only the first of them, and must come back for the rest: the scan
// height is the only thing that leads to a new contract. Real scan, real MongoDB,
// real Postgres 15, the real DEX pool mapping.

import (
	"context"
	"testing"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/bson"
)

func TestDiscovery_ABlockReadWhileItIsWrittenIsReadAgain(t *testing.T) {
	db, mdb := failSetup(t)
	var pools types.ContractMapping
	for _, c := range mapper.GetMappings().Contracts {
		if c.DiscoverEvent == "pool_init" {
			pools = c
		}
	}
	col, other, last := mdb.Collection("contract_state"), mdb.Collection("other"), map[string]uint64{}
	write := func(block int64, contract, log string) {
		t.Helper()
		if _, err := col.InsertOne(context.Background(), bson.M{"id": "out-" + contract, "block_height": block, "contract_id": contract,
			"inputs": bson.A{contract + "-tx"}, "results": bson.A{bson.M{"ok": true, "logs": bson.A{log}}}}); err != nil {
			t.Fatal(err)
		}
	}
	scan := func() {
		t.Helper()
		if err := scanForDiscovery(context.Background(), db, col, other, other, other, pools, last); err != nil {
			t.Fatal(err)
		}
	}
	const start = "pool_init|asset0=hive|asset1=hbd|owner=hive:x|base_fee_bps=8|router=vsc1Router|v=1"
	write(200, "vsc1Busy", "transfer|from=a|to=b|amount=1")
	scan() // between two writes of block 200
	write(200, "vsc1NewPool", start)
	scan()
	write(210, "vsc1NextPool", start)
	scan()
	scan() // reading a block twice adds nothing
	for _, p := range []string{"vsc1NewPool", "vsc1NextPool"} {
		if n := dedupCount(t, db, `SELECT COUNT(*) FROM discovered_contracts WHERE contract_id = $1`, p); n != 1 {
			t.Errorf("%s is known %d times, want once", p, n)
		}
	}
	if n := dedupCount(t, db, `SELECT COUNT(*) FROM contract_logs WHERE contract_address = 'vsc1NewPool'`); n != 1 {
		t.Errorf("its first log is stored %d times, want once", n)
	}
}
