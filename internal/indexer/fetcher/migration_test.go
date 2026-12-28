package fetcher

// HE-MIGRATE-1: a token's holders come from its batch calls and show only once it is
// live. Real MongoDB, real Postgres, the real mappings and views, the logs of the
// migration build (magi_token-contract contract/migration.go).

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
)

const zeros = "0000000000000000000000000000000000000000000000000000000000000000"

type migWorld struct {
	t    *testing.T
	db   *sql.DB
	mdb  *mongo.Database
	h    int64
	last map[string]uint64
}

func migSetup(t *testing.T) *migWorld {
	t.Helper()
	w := &migWorld{t: t, db: pgTestDB(t), mdb: mongoTestDB(t), h: 100, last: map[string]uint64{}}
	m, err := mapper.LoadMappings("../../config/events")
	if err != nil {
		t.Fatal(err)
	}
	v, err := mapper.LoadViews("../../config/events")
	if err != nil {
		t.Fatal(err)
	}
	mapper.UpdateState(m, v)
	for i := 0; i < 2; i++ { // a restart changes nothing
		if err := datalayer.EnsureTables(w.db, m); err != nil {
			t.Fatal(err)
		}
		if err := mapper.EnsureDiscoveredContractsTable(w.db); err != nil {
			t.Fatal(err)
		}
		if err := datalayer.EnsureViews(w.db, v); err != nil {
			t.Fatal(err)
		}
	}
	return w
}

type migOp struct{ contract, action, payload string }

// tx stores a transaction and the outputs its operations left.
func (w *migWorld) tx(id string, ops []migOp, logs map[int][]string) {
	w.t.Helper()
	ctx := context.Background()
	w.h++
	var list bson.A
	for _, o := range ops {
		list = append(list, bson.M{"type": "call", "idx": 0, "data": bson.M{"contract_id": o.contract, "action": o.action, "payload": o.payload}})
	}
	if _, err := w.mdb.Collection("transaction_pool").InsertOne(ctx, bson.M{"id": id, "anchr_height": w.h, "ops": list}); err != nil {
		w.t.Fatal(err)
	}
	for i, o := range ops {
		input := id
		if i > 0 {
			input = fmt.Sprintf("%s-%d", id, i)
		}
		if _, err := w.mdb.Collection("contract_state").InsertOne(ctx, bson.M{"id": "out-" + input, "block_height": w.h, "contract_id": o.contract,
			"inputs": bson.A{input}, "results": bson.A{bson.M{"ok": true, "logs": logs[i]}}}); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *migWorld) one(contract, action, payload string, logs ...string) {
	w.t.Helper()
	w.tx(fmt.Sprintf("%040d", w.h), []migOp{{contract, action, payload}}, map[int][]string{0: logs})
}

func (w *migWorld) poll(contracts ...string) error {
	w.t.Helper()
	c := w.mdb.Collection
	for _, id := range contracts {
		if _, err := mapper.RegisterDiscoveredContract(w.db, id, "init_magi_token", 1); err != nil {
			w.t.Fatal(err)
		}
		if err := processContract(context.Background(), w.db, c("contract_state"), c("block_headers"), c("transaction_pool"), c("hive_blocks"),
			types.ContractMapping{Address: id}, w.last); err != nil {
			return err
		}
	}
	return nil
}

func (w *migWorld) text(q string, args ...any) string {
	w.t.Helper()
	rows, err := w.db.Query(q, args...)
	if err != nil {
		w.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			w.t.Fatal(err)
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

func (w *migWorld) want(what, want, q string, args ...any) {
	w.t.Helper()
	if got := w.text(q, args...); got != want {
		w.t.Fatalf("%s: got %q, want %q", what, got, want)
	}
}

const (
	balances  = `SELECT account || '=' || balance FROM magi_token_balances WHERE contract_id = $1 ORDER BY account`
	overview  = `SELECT symbol || '/' || current_supply || '/' || paused FROM magi_token_overview WHERE contract_id = $1`
	migration = `SELECT name || '/' || batches || '/' || holders || '/' || state FROM magi_token_migrations WHERE contract_id = $1`
)

func initLog(symbol string) string {
	return `{"type":"init_magi_token","attributes":{"owner":"hive:leo.tokens","name":"LEO","symbol":"` + symbol + `","decimals":3,"maxSupply":"1000000000000000000000000000000000"}}`
}

func move(from, to, amount string) string {
	return `{"type":"transfer","attributes":{"from":"` + from + `","to":"` + to + `","amount":"` + amount + `"}}`
}

func TestMigration_HoldersShowOnceTheTokenIsLive(t *testing.T) {
	const leo, other = "vsc1Leo", "vsc1Other"
	w := migSetup(t)
	big := "123456789012345678901234567890" // far over 2^64: stays exact
	w.one(other, "init", "{}", initLog("OTHER"), move("", "hive:alice", "10"), move("hive:alice", "hive:bob", "4"))
	w.one(leo, "init_migration", "leo|r", initLog("LEO"), "mig_init|leo")
	w.one(leo, "migrate_mint", strings.Repeat("a", 64)+"|alice:100,bob:"+big, "mig|1|2")
	if err := w.poll(leo, other); err != nil {
		t.Fatal(err)
	}
	w.want("a running migration", "leo/1/2/running", migration, leo)
	w.want("balances while it runs", "", balances, leo)
	w.want("not in the registry yet", "", overview, leo)
	w.want("another token", "hive:alice=6 hive:bob=4", balances, other)
	w.want("another token", "OTHER/10/false", overview, other)

	// The last two batches in one transaction, the second operation being someone
	// else's call.
	w.tx("beef", []migOp{
		{leo, "migrate_mint", strings.Repeat("b", 64) + "|carol:1"},
		{other, "transfer", "{}"},
		{leo, "migrate_mint", zeros + "|dave:2,erin.x:3"},
	}, map[int][]string{0: {"mig|2|3"}, 1: {move("hive:bob", "hive:alice", "1")}, 2: {"mig|3|5"}})
	w.one(leo, "finalize", "", move("", "contract:vsc1Stake", "50"), "mig_live|leo")
	w.one(leo, "transfer", "", move("hive:alice", "hive:zoe", "100"), move("hive:dave", "", "1"))
	if err := w.poll(leo, other); err != nil {
		t.Fatal(err)
	}
	all := "contract:vsc1Stake=50 hive:bob=" + big + " hive:carol=1 hive:dave=1 hive:erin.x=3 hive:zoe=100"
	w.want("live", all, balances, leo)
	w.want("live", "leo/3/5/live", migration, leo)
	w.want("live", "LEO/123456789012345678901234568045/false", overview, leo)
	w.want("another token", "hive:alice=7 hive:bob=3", balances, other)

	// Read everything again, as after a restart from an older cursor: no copies.
	w.last = map[string]uint64{}
	if err := w.poll(leo, other); err != nil {
		t.Fatal(err)
	}
	w.want("read twice", all, balances, leo)
}

func TestMigration_ACancelledOneNeverShows(t *testing.T) {
	const dead = "vsc1Dead"
	w := migSetup(t)
	w.one(dead, "init_migration", "leo|r", initLog("LEO"), "mig_init|leo")
	w.one(dead, "migrate_mint", zeros+"|alice:100", "mig|1|1")
	w.one(dead, "cancel_migration", "", "mig_cancel|leo")
	if err := w.poll(dead); err != nil {
		t.Fatal(err)
	}
	w.want("cancelled", "leo/1/1/cancelled", migration, dead)
	w.want("cancelled", "", balances, dead)
	w.want("cancelled", "", overview, dead)
}

// A contract can log anything. A batch log with no batch behind it is skipped and
// holds nothing up.
func TestMigration_LogsWithoutABatch(t *testing.T) {
	const fake = "vsc1Fake"
	w := migSetup(t)
	w.one(fake, "x", "", initLog("FAKE"), "mig_init|fake", "mig|1|1")
	w.one(fake, "migrate_mint", zeros+"|alice:-5", "mig|2|2")
	w.one(fake, "migrate_mint", "nothing", "mig|3|3")
	if _, err := w.mdb.Collection("contract_state").InsertOne(context.Background(), bson.M{"id": "no-tx", "block_height": w.h + 1, "contract_id": fake,
		"inputs": bson.A{"unknown"}, "results": bson.A{bson.M{"ok": true, "logs": bson.A{"mig|4|4"}}}}); err != nil {
		t.Fatal(err)
	}
	w.h++
	w.one(fake, "finalize", "", "mig_live|fake", move("", "hive:me", "9"))
	if err := w.poll(fake); err != nil {
		t.Fatal(err)
	}
	w.want("only what is there", "hive:me=9", balances, fake)
}

// When the node's database does not answer, the output is read again later: the
// raw log is not stored without the holders.
func TestMigration_HoldsWhenTheDatabaseIsAway(t *testing.T) {
	const leo = "vsc1Leo"
	w := migSetup(t)
	w.one(leo, "migrate_mint", zeros+"|alice:100", "mig|1|1")
	if _, err := mapper.RegisterDiscoveredContract(w.db, leo, "init_magi_token", 1); err != nil {
		t.Fatal(err)
	}
	ev := types.LogEvent{BlockHeight: 101, TxHash: fmt.Sprintf("%040d", 100), ContractAddress: leo, Log: "mig|1|1", Timestamp: time.Now().Format(time.RFC3339)}
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if err := storeMigrationBatch(gone, w.db, w.mdb.Collection("transaction_pool"), ev); err == nil {
		t.Fatal("a database that does not answer must be an error")
	}
	w.want("nothing stored", "0", `SELECT COUNT(*) FROM magi_token_migration_credit_events`)
	if err := storeMigrationBatch(context.Background(), w.db, w.mdb.Collection("transaction_pool"), ev); err != nil {
		t.Fatal(err)
	}
	w.want("stored", "1", `SELECT COUNT(*) FROM magi_token_migration_credit_events`)
}

// Where an account's stake is: the rows that came over from Hive Engine and the ones
// it made since, per contract.
func TestStakingRows(t *testing.T) {
	const stk, second = "vsc1Stk", "vsc1Second"
	w := migSetup(t)
	w.one(stk, "init_stake", "leo|r", "stk_init|leo|vsc1Leo|604800|4|1|259200")
	w.one(stk, "stake_mint", zeros+"|d|alice|bob:7,s|alice:100,s|carol:5,u|alice|0001:9/3/3/1766500000/86400,w|carol|0001:4/1766500000", "stk_mig|1|5")
	w.one(stk, "stake", "dave|10", "stk_stake|alice|dave|10")
	w.one(stk, "unstake", "5", "stk_unstake|dave|10000|5/1/4/1766500000/151200")
	w.one(stk, "delegate", "bob|2", "stk_delegate|dave|bob|2")
	w.one(stk, "undelegate", "bob|1", "stk_undelegate|dave|bob|10001|1/1766500000")
	// Rewards change no row of an account's stake: the site reads them from the node.
	w.one(stk, "add_reward", "vsc1Leo", "stk_pool|vsc1Leo|1")
	w.one(stk, "claim_reward", "vsc1Leo|erin", "stk_reward|vsc1Leo|erin|7")
	w.one(stk, "stop_reward", "vsc1Leo", "stk_pool|vsc1Leo|0")
	w.one(second, "open_stake", "vsc1New|7|3", "stk_init||vsc1New|604800|3|0|0")
	w.one(second, "stake", "did:pkh:eip155:1:0xAb|3", "stk_stake|did:pkh:eip155:1:0xAb|did:pkh:eip155:1:0xAb|3")
	w.one(second, "stake_mint", "nothing", "stk_mig|1|1") // a log with no batch behind it
	w.one(second, "delegate", "did:pkh:eip155:1:0xCd|1", "stk_delegate|did:pkh:eip155:1:0xAb|did:pkh:eip155:1:0xCd|1")
	c := w.mdb.Collection
	for i := 0; i < 2; i++ {
		w.last = map[string]uint64{}
		for _, id := range []string{stk, second} {
			if _, err := mapper.RegisterDiscoveredContract(w.db, id, "stk_init", 1); err != nil {
				t.Fatal(err)
			}
			if err := processContract(context.Background(), w.db, c("contract_state"), c("block_headers"), c("transaction_pool"), c("hive_blocks"),
				types.ContractMapping{Address: id}, w.last); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.want("contracts", "vsc1Second/vsc1New/604800/3 vsc1Stk/vsc1Leo/604800/4",
		`SELECT contract_id || '/' || token_contract_id || '/' || cooldown || '/' || installments FROM magi_token_staking ORDER BY contract_id`)
	q := `SELECT line FROM magi_token_stake_rows WHERE contract_id = $1 AND account = $2 ORDER BY line COLLATE "C"`
	w.want("alice", "d|alice|bob s|alice u|alice|0001", q, stk, "alice")
	w.want("carol", "s|carol w|carol|0001", q, stk, "carol")
	w.want("dave", "d|dave|bob s|dave u|dave|10000 w|dave|10001", q, stk, "dave")
	w.want("an Ethereum wallet", "d|did:pkh:eip155:1:0xAb|did:pkh:eip155:1:0xCd s|did:pkh:eip155:1:0xAb", q, second, "did:pkh:eip155:1:0xAb")
	w.want("who only received, here", "i|did:pkh:eip155:1:0xCd", q, second, "did:pkh:eip155:1:0xCd")
	w.want("who only received, there and here", "i|bob", q, stk, "bob")
	w.want("since the list came over", "true", `SELECT ((SELECT first_block FROM magi_token_stake_rows WHERE line = 'i|bob') = (SELECT first_block FROM magi_token_stake_rows WHERE line = 'd|alice|bob'))::text`)
	w.want("nobody else", "", q, second, "alice")
	w.want("a reward is no stake", "", q, stk, "erin")
	// Our payout program asks for what is on its way out since a block. Two unstakes of
	// one account are two rows, and a second stake does not make its first one newer.
	w.one(stk, "stake", "dave|3", "stk_stake|alice|dave|3")
	if err := processContract(context.Background(), w.db, c("contract_state"), c("block_headers"), c("transaction_pool"), c("hive_blocks"),
		types.ContractMapping{Address: stk}, w.last); err != nil {
		t.Fatal(err)
	}
	w.want("one row each, with its first block", "true",
		`SELECT (COUNT(*) = COUNT(DISTINCT contract_id || line) AND MIN(first_block) > 0)::text FROM magi_token_stake_rows`)
	w.want("the first stake counts", "true", `SELECT ((SELECT first_block FROM magi_token_stake_rows WHERE line = 's|dave') = (SELECT MIN(indexer_block_height) FROM magi_token_staking_stake_events WHERE account = 'dave'))::text`)
	w.want("on the way out since its block", "w|dave|10001", `SELECT line FROM magi_token_stake_rows WHERE contract_id = $1 AND (line LIKE 'u|%' OR line LIKE 'w|%')
		AND first_block >= (SELECT MIN(indexer_block_height) FROM magi_token_staking_undelegate_events) ORDER BY line`, stk)
}

func TestListings(t *testing.T) {
	const router = "vsc1Brvi4YZHLkocYNAFd7Gf1JpsPjzNnv4i45"
	w := migSetup(t)
	w.one(router, "list_token", "", "lst_pend|n=mycoin|c=vsc1A|by=hive:a")
	w.one(router, "list_token", "", "lst_pend|n=mycoin|c=vsc1B|by=hive:b")
	w.one(router, "list_token", "", "lst_pend|n=next|c=vsc1C|by=hive:c")
	w.one(router, "list_token", "", "lst_pend|n=bad|c=vsc1D|by=hive:d")
	w.one(router, "decline_listing", "", "lst_no|n=bad|c=vsc1D|why=The name of a = bank, sorry.")
	w.one(router, "list_token", "", "lst_pend|n=again|c=vsc1E|by=hive:e")
	w.one(router, "decline_listing", "", "lst_no|n=again|c=vsc1E|why=no")
	w.one(router, "list_token", "", "lst_pend|n=again|c=vsc1E|by=hive:e")
	w.one(router, "list_token", "", "lst_pend|n=late|c=vsc1F|by=hive:f")
	w.one(router, "decline_listing", "", "lst_no|n=late|c=vsc1F|why=no")
	w.one(router, "approve_listing", "", "lst_live|n=late|c=vsc1F")
	w.one(router, "list_token", "", "lst_live|n=leo|c=vsc1Leo")
	w.one(router, "approve_listing", "", "lst_live|n=mycoin|c=vsc1A")
	w.one(router, "suspend_listing", "", "lst_susp|n=leo|on=1")
	c := w.mdb.Collection
	if err := processContract(context.Background(), w.db, c("contract_state"), c("block_headers"), c("transaction_pool"), c("hive_blocks"),
		types.ContractMapping{Address: router}, w.last); err != nil {
		t.Fatal(err)
	}
	q := `SELECT name || '/' || token_contract_id || '/' || state FROM dex_listings ORDER BY name, token_contract_id`
	w.want("listings", "again/vsc1E/pending bad/vsc1D/declined late/vsc1F/live leo/vsc1Leo/suspended mycoin/vsc1A/live mycoin/vsc1B/taken next/vsc1C/pending", q)
	w.want("who asked, and why not", "hive:d: The name of a = bank, sorry.", `SELECT asked_by || ': ' || reason FROM dex_listings WHERE state = 'declined'`)
	w.one(router, "suspend_listing", "", "lst_susp|n=leo|on=0")
	if err := processContract(context.Background(), w.db, c("contract_state"), c("block_headers"), c("transaction_pool"), c("hive_blocks"),
		types.ContractMapping{Address: router}, w.last); err != nil {
		t.Fatal(err)
	}
	w.want("listings", "again/vsc1E/pending bad/vsc1D/declined late/vsc1F/live leo/vsc1Leo/live mycoin/vsc1A/live mycoin/vsc1B/taken next/vsc1C/pending", q)
}
