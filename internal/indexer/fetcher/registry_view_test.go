package fetcher

// INDEXER-REGISTRY-FIRSTMATCH-1 (PER-REPO 55): dex_pool_registry listed every
// contract that logged pool_init. A contract that logs pool_init for a pair
// before the real pool comes first, and Altera / the SDK priced min-out from
// its reserves while the router swapped on the real pool. Real logs, real
// fetcher, real mappings and views for the whole events folder.

import (
	"context"
	"testing"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
	"go.mongodb.org/mongo-driver/bson"
)

const (
	regRouter   = "vsc1Brvi4YZHLkocYNAFd7Gf1JpsPjzNnv4i45" // the router's static mapping
	regFake     = "vsc1FakePoolBtcHbd"
	regReal     = "vsc1RealPoolBtcHbd"
	regMislabel = "vsc1PoolEthHbdRegisteredAsUsdc"
)

func TestRegistryView_OnlyThePoolTheRouterSwapsThrough(t *testing.T) {
	db := pgTestDB(t)
	mdb := mongoTestDB(t)
	m, err := mapper.LoadMappings("../../config/events")
	if err != nil {
		t.Fatal(err)
	}
	v, err := mapper.LoadViews("../../config/events")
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
	doc := func(id, contract string, h int64, logs ...string) bson.M {
		return bson.M{"id": id, "block_height": h, "contract_id": contract, "inputs": bson.A{"dddd0000000000000000000000000000000000" + id[len(id)-2:]},
			"results": bson.A{bson.M{"ok": true, "logs": logs}}}
	}
	if _, err := mdb.Collection("contract_state").InsertMany(context.Background(), []interface{}{
		doc("out-01", regFake, 300, "pool_init|a0=btc|a1=hbd|fee=8"), // first, never registered
		doc("out-02", regReal, 301, "pool_init|a0=btc|a1=hbd|fee=8"),
		doc("out-03", regMislabel, 302, "pool_init|a0=eth|a1=hbd|fee=8"),
		doc("out-04", regRouter, 303, "reg_pool|a0=btc|a1=hbd|pool="+regReal, "reg_pool|a0=hbd|a1=usdc|pool="+regMislabel),
	}); err != nil {
		t.Fatal(err)
	}
	other := mdb.Collection("other")
	tmpl := types.ContractMapping{}
	for _, c := range m.Contracts {
		if c.DiscoverEvent == "pool_init" {
			tmpl = c
		}
	}
	if err := scanForDiscovery(context.Background(), db, mdb.Collection("contract_state"), other, other, other, tmpl, map[string]uint64{}); err != nil {
		t.Fatal(err)
	}
	last := map[string]uint64{}
	for _, c := range []string{regFake, regReal, regMislabel, regRouter} {
		if err := processContract(context.Background(), db, mdb.Collection("contract_state"), other, other, other,
			types.ContractMapping{Address: c}, last); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(`SELECT pool_contract FROM dex_pool_registry`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		got = append(got, p)
	}
	t.Logf("registry: %v", got)
	if len(got) != 1 || got[0] != regReal {
		t.Fatalf("registry %v, want only %s (the pool the router maps btc/hbd to)", got, regReal)
	}
}
