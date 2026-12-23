package fetcher

import (
	"database/sql"
	"fmt"
	"log"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/datalayer"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/mapper"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
)

// deadLetterBatch bounds the kept events retried per poll.
const deadLetterBatch = 100

// storeEvent writes one event: its raw log to contract_logs and, when a
// mapping matches, its typed row (INDEXER-INSERT-FAIL-LOST-1). A write that
// fails on the database is retried; one that still fails is kept in
// indexer_dead_letters and retried every poll, so the indexer goes on and the
// event is never dropped (before, the error was logged and the cursor moved
// past it for good). An error comes back only when the event could not be
// kept either: the caller must hold its cursor below the output.
func storeEvent(db *sql.DB, ev types.LogEvent, mapping *types.EventMapping) error {
	if err := datalayer.WriteWithRetry(func() error { return datalayer.InsertRawLog(db, ev) }); err != nil {
		if dlErr := datalayer.DeadLetter(db, datalayer.DeadRaw, "contract_logs", ev, err); dlErr != nil {
			return fmt.Errorf("contract_logs write failed (%v) and keeping the event failed: %w", err, dlErr)
		}
	}
	if mapping == nil {
		return nil
	}
	return storeTyped(db, ev, mapping)
}

// storeTyped writes the event's typed row, with the same promise.
func storeTyped(db *sql.DB, ev types.LogEvent, mapping *types.EventMapping) error {
	if err := datalayer.WriteWithRetry(func() error { return datalayer.InsertLog(db, *mapping, ev) }); err != nil {
		if dlErr := datalayer.DeadLetter(db, datalayer.DeadTyped, mapping.Table, ev, err); dlErr != nil {
			return fmt.Errorf("%s write failed (%v) and keeping the event failed: %w", mapping.Table, err, dlErr)
		}
	}
	return nil
}

// ReplayDeadLetters retries kept events, the longest-waiting first, up to
// deadLetterBatch per poll. A typed event is matched against the mappings as
// they are now, so a fixed mapping stores what it refused before. A stored
// event leaves the table; one that fails again stays, with its error.
func ReplayDeadLetters(db *sql.DB) {
	rows, err := datalayer.ListDeadLetters(db, deadLetterBatch)
	if err != nil {
		log.Printf("[dead-letter] failed to list kept events: %v", err)
		return
	}
	for _, r := range rows {
		var err error
		if r.Kind == datalayer.DeadRaw {
			err = datalayer.InsertRawLog(db, r.Event)
		} else if m := mapper.FindMapping(r.Event.ContractAddress, r.Event.Log); m == nil {
			err = fmt.Errorf("no mapping matches this log now (was %s)", r.Target)
		} else {
			err = datalayer.InsertLog(db, *m, r.Event)
		}
		if err != nil {
			datalayer.RetryFailed(db, r.ID, err)
			continue
		}
		if err := datalayer.ResolveDeadLetter(db, r.ID); err != nil {
			log.Printf("[dead-letter] event %d stored but not removed (retried again, no copy: the write is idempotent): %v", r.ID, err)
			continue
		}
		log.Printf("[dead-letter] stored on retry: %s %s block %d tx %s", r.Kind, r.Target, r.Event.BlockHeight, r.Event.TxHash)
	}
}
