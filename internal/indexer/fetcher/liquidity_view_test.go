package fetcher

// INDEXER-NODESHARE-MISBOOK-1 (PER-REPO 54): dex_pool_liquidity subtracted the
// pendulum node share (ns) from the output asset on every swap. For a swap
// whose output is not HBD the node keeps ns in the output reserve (it sells
// it back to the pool) and moves nb HBD out of the HBD reserve
// (go-vsc-node incentive-pendulum/wasm/applier.go ApplySwapFees); the
// contract then takes the network credit nc out of the output reserve
// (dex-contracts contracts/dex/main.go DX-H1). Real pool logs go through the
// real fetcher into Postgres; the real view is compared with the reserves
// those rules give.

import (
	"context"
	"testing"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/bson"
)

const liqPool = "vsc1LiqPoolBtcHbd"

// liqSwap is one swap as the node and the contract apply it.
type liqSwap struct {
	in, out        string
	x, userOut     int64 // input, what the recipient gets
	lp, ns, nc, nb int64 // pendulum split (output asset; nb in HBD)
	legacyMagi     int64 // > 0: a v1 fee log (magi_fee leaves the output asset)
}

func TestLiquidityView_BooksTheNodeShareAsTheNodeDoes(t *testing.T) {
	db := pgTestDB(t)
	mdb := mongoTestDB(t)
	m, err := mapper.LoadMappings("../../config/events/dex_pool_mappings.yaml")
	if err != nil {
		t.Fatal(err)
	}
	v, err := mapper.LoadViews("../../config/events/dex_pool_views.yaml")
	if err != nil {
		t.Fatal(err)
	}
	mapper.UpdateState(m, v)
	if err := datalayer.EnsureTables(db, m); err != nil {
		t.Fatal(err)
	}
	if err := mapper.EnsureDiscoveredContractsTable(db); err != nil {
		t.Fatal(err)
	}
	if err := datalayer.EnsureViews(db, v); err != nil {
		t.Fatal(err)
	}
	if _, err := mapper.RegisterDiscoveredContract(db, liqPool, "pool_init", 1); err != nil {
		t.Fatal(err)
	}

	swaps := []liqSwap{
		{in: "hbd", out: "btc", x: 10000, userOut: 9800, lp: 30, ns: 60, nc: 20, nb: 59}, // output not HBD
		{in: "btc", out: "hbd", x: 5000, userOut: 4900, lp: 20, ns: 40, nc: 10, nb: 40},  // output HBD
		{in: "hbd", out: "btc", x: 1000, userOut: 980, legacyMagi: 3},                    // v1 fee log
		{in: "hbd", out: "btc", x: 7000, userOut: 6850, lp: 21, ns: 42, nc: 14, nb: 43},
	}
	// Reserves as the node (applier) and the contract move them.
	r := map[string]int64{"btc": 1_000_000, "hbd": 1_000_000}
	logs := []string{"pool_init|a0=btc|a1=hbd|fee=8", "add_liq|p=hive:lp|a0=1000000|a1=1000000|lp=1000000"}
	for _, s := range swaps {
		r[s.in] += s.x
		r[s.out] -= s.userOut
		if s.legacyMagi > 0 {
			r[s.out] -= s.legacyMagi
			logs = append(logs, "fee|a="+s.out+"|t="+itoa(s.legacyMagi*2)+"|m="+itoa(s.legacyMagi)+"|lp="+itoa(s.legacyMagi))
		} else {
			if s.out == "hbd" {
				r["hbd"] -= s.ns // node share leaves Y as HBD
			} else {
				r[s.in] -= s.nb // sold back: nb HBD leaves X
			}
			r[s.out] -= s.nc // DX-H1: network credit leaves the output reserve
			logs = append(logs, "fee|a="+s.out+"|lp="+itoa(s.lp)+"|ns="+itoa(s.ns)+"|nc="+itoa(s.nc)+"|nb="+itoa(s.nb)+"|m=10000|s=10000")
		}
		logs = append(logs, "swap|in="+s.in+"|out="+s.out+"|ai="+itoa(s.x)+"|ao="+itoa(s.userOut)+"|to=hive:u")
	}
	if _, err := mdb.Collection("contract_state").InsertOne(context.Background(), bson.M{
		"id": "out-liq", "block_height": int64(200), "contract_id": liqPool, "inputs": bson.A{"cccc000000000000000000000000000000000001"},
		"results": bson.A{bson.M{"ok": true, "logs": logs}}}); err != nil {
		t.Fatal(err)
	}
	other := mdb.Collection("other")
	if err := processContract(context.Background(), db, mdb.Collection("contract_state"), other, other, other,
		types.ContractMapping{Address: liqPool}, map[string]uint64{}); err != nil {
		t.Fatal(err)
	}
	var r0, r1 int64
	if err := db.QueryRow(`SELECT reserve0, reserve1 FROM dex_pool_liquidity WHERE pool_contract = $1`, liqPool).Scan(&r0, &r1); err != nil {
		t.Fatal(err)
	}
	t.Logf("node/contract: btc %d hbd %d | view: btc %d hbd %d", r["btc"], r["hbd"], r0, r1)
	if r0 != r["btc"] || r1 != r["hbd"] {
		t.Fatalf("view reserves btc %d hbd %d, the node's are btc %d hbd %d", r0, r1, r["btc"], r["hbd"])
	}
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var b []byte
	for v > 0 {
		b = append([]byte{byte('0' + v%10)}, b...)
		v /= 10
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}
