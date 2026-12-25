package fetcher

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
)

// HE-MIGRATE-1: a token that comes over from Hive Engine gets its holders in
// batches. A batch logs only "mig|{batches}|{holders}": a line per holder would
// double its RC. The holders are in the call itself, which the node keeps in
// transaction_pool and whose content the contract has checked against the holder
// list's hash. They are stored as mig_credit events; the balance views count them
// once the token is live. The staking contract's list comes the same way, and is
// stored as stk_line events.

// batchKind says what a batch's log stands for. No contract logs the event itself.
type batchKind struct {
	event, action string
	attributes    func(row, value string) map[string]string // nil: not a row
}

var batchKinds = map[string]batchKind{
	"mig": {"mig_credit", "migrate_mint", func(account, amount string) map[string]string {
		if account == "" || amount == "" || strings.Trim(amount, "0123456789") != "" {
			return nil
		}
		return map[string]string{"account": "hive:" + account, "amount": amount}
	}},
	// s|alice, d|alice|bob, u|alice|0001 or w|alice|0001: a state row of the contract
	"stk_mig": {"stk_line", "stake_mint", func(line, value string) map[string]string {
		k := strings.Split(line, "|")
		if len(k) < 2 || len(k) > 3 || k[1] == "" || value == "" {
			return nil
		}
		return map[string]string{"account": k[1], "line": line}
	}},
}

type poolOp struct {
	Type string `bson:"type"`
	Data struct {
		ContractID string `bson:"contract_id"`
		Action     string `bson:"action"`
		Payload    string `bson:"payload"`
	} `bson:"data"`
}

// storeMigrationBatch stores the holders behind a batch's log. Any other log is
// left alone. An error means the database did not answer: the caller holds its
// cursor and reads the output again. A log with no batch behind it (someone's
// own contract writing "mig|1|1") is told and skipped: it must not hold anything.
func storeMigrationBatch(ctx context.Context, db *sql.DB, txPoolCol *mongo.Collection, ev types.LogEvent) error {
	tag, _, _ := strings.Cut(ev.Log, "|")
	kind, ok := batchKinds[tag]
	if !ok {
		return nil
	}
	mapping := mapper.FindMapping(ev.ContractAddress, `{"type":"`+kind.event+`"}`)
	if mapping == nil {
		return nil // neither a token nor its staking contract
	}
	ctx, cancel := context.WithTimeout(ctx, mongoLookupTimeout)
	defer cancel()
	var tx struct {
		Ops []poolOp `bson:"ops"`
	}
	raw, err := txPoolCol.FindOne(ctx, bson.M{"id": txPoolID(ev.TxHash)}).Raw()
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return fmt.Errorf("reading the migration batch %s: %w", ev.TxHash, err)
	}
	if err == nil {
		err = bson.Unmarshal(raw, &tx)
	}
	var rows []string
	if err == nil {
		rows, err = batchRows(tx.Ops, ev, kind)
	}
	if err != nil {
		log.Printf("[migration] ERROR: %s logged %q in %s, but its rows cannot be read: %v", ev.ContractAddress, ev.Log, ev.TxHash, err)
		return nil
	}
	for _, row := range rows {
		credit := ev
		credit.Log, credit.Occurrence = row, 0
		if err := storeTyped(db, credit, mapping); err != nil {
			return err
		}
	}
	return nil
}

// batchRows finds the call behind the log and makes its events.
func batchRows(ops []poolOp, ev types.LogEvent, kind batchKind) ([]string, error) {
	// The log's id names the operation: "{tx}" is the first, "{tx}-2" the third.
	at := 0
	if _, n, ok := strings.Cut(ev.TxHash, "-"); ok {
		at, _ = strconv.Atoi(n)
	}
	is := func(o poolOp) bool {
		return o.Type == "call" && o.Data.ContractID == ev.ContractAddress && o.Data.Action == kind.action
	}
	if at < 0 || at >= len(ops) || !is(ops[at]) {
		return nil, fmt.Errorf("the transaction has no %s for this contract there", kind.action)
	}
	_, batch, ok := strings.Cut(ops[at].Data.Payload, "|")
	if !ok {
		return nil, errors.New("the payload is not a batch")
	}
	var out []string
	for _, row := range strings.Split(batch, ",") {
		key, value, _ := strings.Cut(row, ":")
		attributes := kind.attributes(key, value)
		if attributes == nil {
			return nil, fmt.Errorf("bad row %q", row)
		}
		b, err := json.Marshal(map[string]any{"type": kind.event, "attributes": attributes})
		if err != nil {
			return nil, err
		}
		out = append(out, string(b))
	}
	return out, nil
}
