package fetcher

import (
	"database/sql"
	"log"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
)

// BackfillFromGeneric replays logs stored in the generic `contract_logs` table
// into contract-specific tables using the *latest* mappings.
func BackfillFromGeneric(db *sql.DB) error {
	current := mapper.GetMappings()
	if current == nil {
		log.Println("[backfill] no mappings loaded; skipping replay")
		return nil
	}

	for _, contract := range current.Contracts {
		addr := contract.Address
		if addr == "" {
			continue
		}

		log.Printf("[backfill] Replaying logs for contract %s", addr)

		var rows *sql.Rows
		var err error

		// Respect optional fromBlockHeight
		if contract.FromBlockHeight != nil {
			rows, err = db.Query(`
				SELECT block_height, tx_hash, contract_address, log, ts, log_occ
				FROM contract_logs
				WHERE contract_address = $1
				  AND block_height >= $2
				ORDER BY block_height ASC`,
				addr, *contract.FromBlockHeight,
			)
		} else {
			rows, err = db.Query(`
				SELECT block_height, tx_hash, contract_address, log, ts, log_occ
				FROM contract_logs
				WHERE contract_address = $1
				ORDER BY block_height ASC`,
				addr,
			)
		}

		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var ev types.LogEvent
			if err := rows.Scan(&ev.BlockHeight, &ev.TxHash, &ev.ContractAddress, &ev.Log, &ev.Timestamp, &ev.Occurrence); err != nil {
				return err
			}

			// Find the correct event mapping under this contract
			if mapping := mapper.FindMapping(ev.ContractAddress, ev.Log); mapping != nil {
				if err := datalayer.InsertLog(db, *mapping, ev); err != nil {
					log.Printf("[backfill] insert failed: %v", err)
				}
			} else {
				log.Printf("[backfill] no mapping found for log in contract %s: %s", addr, ev.Log)
			}
		}

		if err := rows.Err(); err != nil {
			return err
		}
	}

	return nil
}

// ReplayCollapsedLogs restores the typed rows the old event key merged away
// (INDEXER-DEDUP-CROSS-CONTRACT-1): two contracts logging the same text in one
// tx kept one row (live: tx 90b72524, two pools' "fee|t=2|m=1|lp=1", one fee
// row). contract_logs kept both (its key had the contract), so each such raw
// log is inserted again; a row that is already there conflicts and is left
// alone. Only these groups are replayed, nothing else of the history. Safe on
// every start.
func ReplayCollapsedLogs(db *sql.DB) error {
	rows, err := db.Query(`
		SELECT c.block_height, c.tx_hash, c.contract_address, c.log, c.ts, c.log_occ
		FROM contract_logs c
		WHERE EXISTS (
			SELECT 1 FROM contract_logs d
			WHERE d.block_height = c.block_height AND d.tx_hash = c.tx_hash
			  AND d.log_hash = c.log_hash AND d.contract_address <> c.contract_address)
		ORDER BY c.block_height, c.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var evs []types.LogEvent
	for rows.Next() {
		var ev types.LogEvent
		if err := rows.Scan(&ev.BlockHeight, &ev.TxHash, &ev.ContractAddress, &ev.Log, &ev.Timestamp, &ev.Occurrence); err != nil {
			return err
		}
		evs = append(evs, ev)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	replayed := 0
	for _, ev := range evs {
		if mapping := mapper.FindMapping(ev.ContractAddress, ev.Log); mapping != nil {
			// A failed write is kept and retried (INDEXER-INSERT-FAIL-LOST-1).
			if err := storeEvent(db, ev, mapping); err != nil {
				return err
			}
			replayed++
		}
	}
	if replayed > 0 {
		log.Printf("[replay] %d raw log(s) shared by two contracts in one tx re-inserted (existing rows unchanged)", replayed)
	}
	return nil
}
