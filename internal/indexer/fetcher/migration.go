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
// once the token is live.

// migrationCredit is the event stored per holder. No contract logs it.
const migrationCredit = "mig_credit"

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
	if !strings.HasPrefix(ev.Log, "mig|") {
		return nil
	}
	mapping := mapper.FindMapping(ev.ContractAddress, `{"type":"`+migrationCredit+`"}`)
	if mapping == nil {
		return nil // not a token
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
		rows, err = batchRows(tx.Ops, ev)
	}
	if err != nil {
		log.Printf("[migration] ERROR: %s logged %q in %s, but its holders cannot be read: %v", ev.ContractAddress, ev.Log, ev.TxHash, err)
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

// batchRows finds the migrate_mint call behind the log and makes its events.
func batchRows(ops []poolOp, ev types.LogEvent) ([]string, error) {
	// The log's id names the operation: "{tx}" is the first, "{tx}-2" the third.
	at := 0
	if _, n, ok := strings.Cut(ev.TxHash, "-"); ok {
		at, _ = strconv.Atoi(n)
	}
	is := func(o poolOp) bool {
		return o.Type == "call" && o.Data.ContractID == ev.ContractAddress && o.Data.Action == "migrate_mint"
	}
	if at < 0 || at >= len(ops) || !is(ops[at]) {
		return nil, errors.New("the transaction has no migrate_mint for this contract there")
	}
	_, batch, ok := strings.Cut(ops[at].Data.Payload, "|")
	if !ok {
		return nil, errors.New("the payload is not a batch")
	}
	var out []string
	for _, row := range strings.Split(batch, ",") {
		account, amount, ok := strings.Cut(row, ":")
		if !ok || account == "" || amount == "" || strings.Trim(amount, "0123456789") != "" {
			return nil, fmt.Errorf("bad row %q", row)
		}
		b, err := json.Marshal(map[string]any{"type": migrationCredit, "attributes": map[string]string{"account": "hive:" + account, "amount": amount}})
		if err != nil {
			return nil, err
		}
		out = append(out, string(b))
	}
	return out, nil
}
