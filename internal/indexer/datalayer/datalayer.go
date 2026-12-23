package datalayer

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/parser"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
)

// EnsureTables creates all required database tables.
//
// It creates:
//  1. A generic `contract_logs` table for storing all raw logs.
//  2. A contract-specific table for each mapping defined in MappingFile.Contracts.Events.
//     Each contract table has schema defined by the mapping (string/numeric/bool).
//
// This allows both a canonical store of all logs and structured, query-friendly
// tables per contract.
func EnsureTables(db *sql.DB, mappings *types.MappingFile) error {
	// Create generic log storage table
	_, err := db.Exec(`
	CREATE TABLE IF NOT EXISTS contract_logs (
		id SERIAL PRIMARY KEY,
		block_height BIGINT,
		tx_hash TEXT,
		contract_address TEXT,
		log TEXT,
		log_hash TEXT GENERATED ALWAYS AS (md5(log)) STORED,
		ts TIMESTAMP,
		log_occ INT NOT NULL DEFAULT 0
	)`)
	if err != nil {
		return err
	}
	if err := ensureRawLogKey(db); err != nil {
		return err
	}
	if err := ensureDeadLetterTable(db); err != nil {
		return err
	}

	// Create contract-specific tables based on schema in mapping
	for _, contract := range mappings.Contracts {
		for _, m := range contract.Events {
			cols := []string{
				"indexer_id SERIAL PRIMARY KEY",
				"indexer_block_height BIGINT",
				"indexer_tx_hash TEXT",
				"indexer_output_hash TEXT",
				"indexer_ts TIMESTAMP",
				"indexer_log_hash TEXT",
				"indexer_contract_id TEXT",
			}

			// Add user-defined schema columns
			for col, typ := range m.Schema {
				switch typ {
				case "string":
					cols = append(cols, fmt.Sprintf("%s TEXT", pqQuoteIdent(col)))
				case "numeric":
					cols = append(cols, fmt.Sprintf("%s NUMERIC", pqQuoteIdent(col)))
				case "bool", "boolean":
					cols = append(cols, fmt.Sprintf("%s BOOLEAN", pqQuoteIdent(col)))
				}
			}

			// Build CREATE TABLE statement with unique constraint on block/tx
			stmt := fmt.Sprintf(
				`CREATE TABLE IF NOT EXISTS %s (%s)`,
				pqQuoteIdent(m.Table), strings.Join(cols, ", "),
			)
			if _, err := db.Exec(stmt); err != nil {
				return err
			}

			// Ensure all mapped columns exist on already-created tables.
			for col, typ := range m.Schema {
				var sqlType string
				switch typ {
				case "string":
					sqlType = "TEXT"
				case "numeric":
					sqlType = "NUMERIC"
				case "bool", "boolean":
					sqlType = "BOOLEAN"
				}
				if sqlType == "" {
					continue
				}
				if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, pqQuoteIdent(m.Table), pqQuoteIdent(col), sqlType)); err != nil {
					return err
				}
			}

			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS indexer_output_hash TEXT`, pqQuoteIdent(m.Table))); err != nil {
				return err
			}

			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS indexer_log_hash TEXT`, pqQuoteIdent(m.Table))); err != nil {
				return err
			}

			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS indexer_contract_id TEXT`, pqQuoteIdent(m.Table))); err != nil {
				return err
			}

			idxName := fmt.Sprintf("%s_log_hash_idx", sanitizeIdent(m.Table))
			if _, err := db.Exec(fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS %s ON %s (indexer_log_hash)`, pqQuoteIdent(idxName), pqQuoteIdent(m.Table))); err != nil {
				return err
			}

			if err := rekeyLegacyRows(db, m.Table); err != nil {
				return err
			}

			for _, list := range m.Indexes {
				var on []string
				for _, col := range strings.Split(list, ",") {
					on = append(on, pqQuoteIdent(strings.TrimSpace(col)))
				}
				name := sanitizeIdent(m.Table + "_" + strings.NewReplacer(",", "_", " ", "").Replace(list) + "_idx")
				if _, err := db.Exec(fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (%s)`, pqQuoteIdent(name), pqQuoteIdent(m.Table), strings.Join(on, ", "))); err != nil {
					return err
				}
			}

			log.Println("Ensured table:", m.Table)
		}
	}
	return nil
}

// ensureRawLogKey makes contract_logs keep two identical logs of one contract
// in one tx (INDEXER-DEDUP-CROSS-CONTRACT-1): the unique key gains log_occ.
// Existing rows are the first of their kind (the old key dropped the rest), so
// they keep log_occ 0. The new index is built before the old constraint goes,
// so the table is never without a unique key.
func ensureRawLogKey(db *sql.DB) error {
	if _, err := db.Exec(`ALTER TABLE contract_logs ADD COLUMN IF NOT EXISTS log_occ INT NOT NULL DEFAULT 0`); err != nil {
		return err
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS contract_logs_event_key
		ON contract_logs (block_height, tx_hash, contract_address, log_hash, log_occ)`); err != nil {
		return err
	}
	rows, err := db.Query(`SELECT conname FROM pg_constraint
		WHERE conrelid = 'contract_logs'::regclass AND contype = 'u'`)
	if err != nil {
		return err
	}
	var old []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		old = append(old, name)
	}
	rows.Close()
	for _, name := range old {
		if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE contract_logs DROP CONSTRAINT %s`, pqQuoteIdent(name))); err != nil {
			return err
		}
		log.Printf("[schema] contract_logs: dropped the old unique key %s (identical logs are now kept)", name)
	}
	return nil
}

// rekeyLegacyRows moves a typed table's rows written under the old event key
// (block:tx:log, INDEXER-DEDUP-CROSS-CONTRACT-1) to the new one, EventKey with
// occurrence 0: the old key kept only the first of identical logs, so every
// old row is an occurrence 0 of its own contract. indexer_key_v marks the key
// a row carries (1 old, 2 new); a row an older binary writes gets 1 and is
// moved on the next start, so a restart or rollback never leaves an old key
// that a re-read would insert a second time.
func rekeyLegacyRows(db *sql.DB, table string) error {
	t := pqQuoteIdent(table)
	if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS indexer_key_v SMALLINT NOT NULL DEFAULT 1`, t)); err != nil {
		return err
	}
	// An old-key row whose new key is already taken is a second copy of that
	// event (an older binary read it again after a rollback): drop it, or
	// the UPDATE below would hit the unique index and the indexer would not
	// start.
	if res, err := db.Exec(fmt.Sprintf(`DELETE FROM %[1]s o
		WHERE o.indexer_key_v = 1 AND o.indexer_log_hash IS NOT NULL AND o.indexer_contract_id IS NOT NULL
		  AND EXISTS (SELECT 1 FROM %[1]s n WHERE n.indexer_log_hash =
		      encode(sha256(convert_to(o.indexer_log_hash || ':' || o.indexer_contract_id || ':0', 'UTF8')), 'hex'))`, t)); err != nil {
		return fmt.Errorf("rekey %s: %w", table, err)
	} else if n, _ := res.RowsAffected(); n > 0 {
		log.Printf("[schema] %s: %d old-key copy(ies) of rows already on the new key dropped", table, n)
	}
	res, err := db.Exec(fmt.Sprintf(`UPDATE %s
		SET indexer_log_hash = encode(sha256(convert_to(indexer_log_hash || ':' || indexer_contract_id || ':0', 'UTF8')), 'hex'),
		    indexer_key_v = 2
		WHERE indexer_key_v = 1 AND indexer_log_hash IS NOT NULL AND indexer_contract_id IS NOT NULL`, t))
	if err != nil {
		return fmt.Errorf("rekey %s: %w", table, err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		log.Printf("[schema] %s: %d row(s) moved to the per-contract event key", table, n)
	}
	var left int64
	if err := db.QueryRow(fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE indexer_key_v = 1`, t)).Scan(&left); err == nil && left > 0 {
		log.Printf("[schema] WARNING %s: %d row(s) have no contract id and keep the old key", table, left)
	}
	return nil
}

// EventKey is a typed row's unique key: the old key (sha256 of
// "block:tx:log") extended with the contract and the log's occurrence among
// identical logs of that contract output, so identical logs from two
// contracts, or twice from one, are two rows (INDEXER-DEDUP-CROSS-CONTRACT-1).
// Midgard keys an event by its position the same way (block, tx, event index).
func EventKey(blockHeight uint64, txHash, logStr, contract string, occurrence int) string {
	base := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%s", blockHeight, txHash, logStr)))
	k := sha256.Sum256([]byte(hex.EncodeToString(base[:]) + ":" + contract + ":" + strconv.Itoa(occurrence)))
	return hex.EncodeToString(k[:])
}

func sanitizeIdent(name string) string {
	replacer := strings.NewReplacer("\"", "_", ".", "_")
	return replacer.Replace(name)
}

// EnsureViews creates or updates all SQL views defined in views.yaml.
func EnsureViews(db *sql.DB, views *types.ViewsFile) error {
	for _, v := range views.Views {
		_, err := db.Exec(v.SQL)
		if err != nil {
			return fmt.Errorf("failed to create/update view %s: %w", v.Name, err)
		}
		log.Printf("[views] created/updated view: %s", v.Name)
	}
	return nil
}

// PruneTables drops tables in Postgres that are not in mappings.yaml.
// Skips contract_logs and any table starting with cst_.
func PruneTables(db *sql.DB, mappings *types.MappingFile) error {
	// Collect desired tables
	desired := map[string]struct{}{"contract_logs": {}, "discovered_contracts": {}}
	for _, contract := range mappings.Contracts {
		for _, m := range contract.Events {
			desired[m.Table] = struct{}{}
		}
	}

	rows, err := db.Query(`
		SELECT table_name
		FROM information_schema.tables
		WHERE table_schema = 'public'
		  AND table_type = 'BASE TABLE'`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		if _, ok := desired[name]; !ok && !strings.HasPrefix(name, "cst_") {
			log.Printf("[prune] dropping table %s", name)
			if _, err := db.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS %s CASCADE`, pqQuoteIdent(name))); err != nil {
				log.Printf("[prune] failed to drop table %s: %v", name, err)
			}
		}
	}
	return nil
}

// PruneViews drops views in Postgres that are not in views.yaml.
// Skips any view starting with cst_.
func PruneViews(db *sql.DB, views *types.ViewsFile) error {
	desired := make(map[string]struct{})
	for _, v := range views.Views {
		desired[v.Name] = struct{}{}
	}

	rows, err := db.Query(`
		SELECT table_name
		FROM information_schema.views
		WHERE table_schema = 'public'`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		if _, ok := desired[name]; !ok && !strings.HasPrefix(name, "cst_") {
			log.Printf("[prune] dropping view %s", name)
			if _, err := db.Exec(fmt.Sprintf(`DROP VIEW IF EXISTS %s CASCADE`, pqQuoteIdent(name))); err != nil {
				log.Printf("[prune] failed to drop view %s: %v", name, err)
			}
		}
	}
	return nil
}

// GetLastIndexedBlock returns the highest block number already stored
// in the generic `contract_logs` table for a given contract.
// Returns -1 if no blocks are found or on error.
func GetLastIndexedBlock(db *sql.DB, contract string) int64 {
	var height sql.NullInt64
	err := db.QueryRow(
		`SELECT MAX(block_height) FROM contract_logs WHERE contract_address = $1`,
		contract,
	).Scan(&height)
	if err != nil {
		log.Println("GetLastIndexedBlock error:", err)
		return -1
	}
	if height.Valid {
		return height.Int64
	}
	return -1
}

// BuildInsertSQL builds the INSERT statement and values without executing.
// Deduplication is enforced with `ON CONFLICT DO NOTHING` on (block_height, tx_hash).
func BuildInsertSQL(mapping types.EventMapping, ev types.LogEvent) (string, []interface{}) {
	parsed := parser.ParseLog(mapping, ev.Log)

	// Core fields
	logHash := EventKey(ev.BlockHeight, ev.TxHash, ev.Log, ev.ContractAddress, ev.Occurrence)

	cols := []string{"indexer_block_height", "indexer_tx_hash", "indexer_output_hash", "indexer_ts", "indexer_log_hash", "indexer_contract_id", "indexer_key_v"}
	vals := []interface{}{ev.BlockHeight, ev.TxHash, ev.OutputHash, ev.Timestamp, logHash, ev.ContractAddress, 2}
	placeholders := []string{"$1", "$2", "$3", "$4", "$5", "$6", "$7"}
	i := 8

	// Add dynamic columns extracted from the log
	for col, val := range parsed {
		cols = append(cols, pqQuoteIdent(col))
		vals = append(vals, val)
		placeholders = append(placeholders, fmt.Sprintf("$%d", i))
		i++
	}

	// Construct final SQL
	stmt := fmt.Sprintf(
		`INSERT INTO %s (%s) VALUES (%s) ON CONFLICT DO NOTHING`,
		pqQuoteIdent(mapping.Table),
		strings.Join(cols, ","),
		strings.Join(placeholders, ","),
	)

	return stmt, vals
}

// InsertLog builds and executes the INSERT against the DB.
func InsertLog(db *sql.DB, mapping types.EventMapping, ev types.LogEvent) error {
	stmt, vals := BuildInsertSQL(mapping, ev)
	_, err := db.Exec(stmt, vals...)
	return err
}

// InsertRawLog writes the event's raw log to contract_logs.
func InsertRawLog(db *sql.DB, ev types.LogEvent) error {
	_, err := db.Exec(
		`INSERT INTO contract_logs (block_height, tx_hash, contract_address, log, ts, log_occ)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT DO NOTHING`,
		ev.BlockHeight, ev.TxHash, ev.ContractAddress, ev.Log, ev.Timestamp, ev.Occurrence,
	)
	return err
}

// writeBackoff is the wait before each retry of a write that failed on the
// database link or load (INDEXER-INSERT-FAIL-LOST-1).
var writeBackoff = []time.Duration{250 * time.Millisecond, time.Second}

// retryable reports whether a write error is about the database (link, load,
// shutdown, a timeout, a deadlock), so the same write can work a moment
// later, rather than about the row itself (bad value, bad text, missing
// column), which fails the same way every time.
func retryable(err error) bool {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		switch pqErr.Code.Class() {
		case "08", "40", "53", "57", "58":
			return true
		}
		return false
	}
	return true // connection reset, EOF, bad conn: not about the row
}

// WriteWithRetry runs a write, and again after a short wait while it fails
// on the database rather than on the row.
func WriteWithRetry(write func() error) error {
	err := write()
	for i := 0; err != nil && retryable(err) && i < len(writeBackoff); i++ {
		time.Sleep(writeBackoff[i])
		err = write()
	}
	return err
}

// Dead-letter kinds: which write failed.
const (
	DeadRaw   = "raw"   // contract_logs
	DeadTyped = "typed" // the mapping's table
)

// ensureDeadLetterTable creates indexer_dead_letters (INDEXER-INSERT-FAIL-
// LOST-1): an event whose write failed is kept here, retried every poll and
// removed once it is stored, so the indexer goes on with the next event and
// never drops one. The log is kept as bytes: a log Postgres refuses as text
// (a NUL byte) must still be kept.
func ensureDeadLetterTable(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS indexer_dead_letters (
			id BIGSERIAL PRIMARY KEY,
			kind TEXT NOT NULL,
			target TEXT NOT NULL,
			block_height BIGINT NOT NULL,
			tx_hash TEXT NOT NULL,
			output_hash TEXT NOT NULL DEFAULT '',
			contract_address TEXT NOT NULL,
			log BYTEA NOT NULL,
			log_md5 TEXT GENERATED ALWAYS AS (md5(log)) STORED,
			log_occ INT NOT NULL DEFAULT 0,
			ts TEXT NOT NULL DEFAULT '',
			attempts INT NOT NULL DEFAULT 1,
			last_error TEXT,
			first_failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			last_failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (kind, target, block_height, tx_hash, contract_address, log_md5, log_occ)
		)`)
	if err != nil {
		return fmt.Errorf("failed to create indexer_dead_letters: %w", err)
	}
	return nil
}

// cleanText makes a value safe for a TEXT column (no NUL, valid UTF-8), so
// the dead letter itself can always be written.
func cleanText(v string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(v, "\x00", ""), "?")
}

// DeadLetter keeps an event whose write failed. The same event failing again
// only bumps attempts. An error here means the event is not stored anywhere:
// the caller must not move its cursor past it.
func DeadLetter(db *sql.DB, kind, target string, ev types.LogEvent, cause error) error {
	err := WriteWithRetry(func() error {
		_, err := db.Exec(`
			INSERT INTO indexer_dead_letters
				(kind, target, block_height, tx_hash, output_hash, contract_address, log, log_occ, ts, last_error)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			ON CONFLICT (kind, target, block_height, tx_hash, contract_address, log_md5, log_occ)
			DO UPDATE SET attempts = indexer_dead_letters.attempts + 1,
				last_error = EXCLUDED.last_error, last_failed_at = NOW()`,
			kind, cleanText(target), ev.BlockHeight, cleanText(ev.TxHash), cleanText(ev.OutputHash),
			cleanText(ev.ContractAddress), []byte(ev.Log), ev.Occurrence, cleanText(ev.Timestamp),
			cleanText(cause.Error()))
		return err
	})
	if err == nil {
		log.Printf("[dead-letter] %s write to %s failed, event kept for retry (block %d tx %s contract %s): %v",
			kind, target, ev.BlockHeight, ev.TxHash, ev.ContractAddress, cause)
	}
	return err
}

// DeadLetterRow is one kept event.
type DeadLetterRow struct {
	ID     int64
	Kind   string
	Target string
	Event  types.LogEvent
}

// ListDeadLetters returns up to limit kept events, the longest-waiting retry
// first, so one that keeps failing does not starve the rest.
func ListDeadLetters(db *sql.DB, limit int) ([]DeadLetterRow, error) {
	rows, err := db.Query(`
		SELECT id, kind, target, block_height, tx_hash, output_hash, contract_address, log, log_occ, ts
		FROM indexer_dead_letters ORDER BY last_failed_at, id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeadLetterRow
	for rows.Next() {
		var r DeadLetterRow
		var logBytes []byte
		if err := rows.Scan(&r.ID, &r.Kind, &r.Target, &r.Event.BlockHeight, &r.Event.TxHash, &r.Event.OutputHash,
			&r.Event.ContractAddress, &logBytes, &r.Event.Occurrence, &r.Event.Timestamp); err != nil {
			return nil, err
		}
		r.Event.Log = string(logBytes)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ResolveDeadLetter removes a kept event that is now stored.
func ResolveDeadLetter(db *sql.DB, id int64) error {
	_, err := db.Exec(`DELETE FROM indexer_dead_letters WHERE id = $1`, id)
	return err
}

// RetryFailed records another failed retry of a kept event.
func RetryFailed(db *sql.DB, id int64, cause error) {
	if _, err := db.Exec(`UPDATE indexer_dead_letters SET attempts = attempts + 1,
		last_error = $2, last_failed_at = NOW() WHERE id = $1`, id, cleanText(cause.Error())); err != nil {
		log.Printf("[dead-letter] failed to record retry of %d: %v", id, err)
	}
}

// pqQuoteIdent safely quotes PostgreSQL identifiers (table/column names).
func pqQuoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// EnsureHealthView creates the indexer_health view for monitoring via Hasura.
// The first four columns describe indexed data (from contract_logs). The rest
// come from indexer_heartbeat and describe liveness: last_update only moves
// when a tracked contract emits a log, so on its own it cannot tell a quiet
// chain from an indexer that has lost MongoDB.
//
// status is 'ok', 'starting' (no poll yet), 'stale' (no successful poll for
// 10 minutes), 'node_behind' (polls succeed but MongoDB's newest Hive block
// is over 10 minutes old, i.e. the node itself stopped syncing) or 'degraded'
// (polls succeed but some events could not be stored yet: they wait in
// indexer_dead_letters and are retried every poll). The columns stay as they
// were, so an older binary started on this database (rollback) can still
// replace the view.
func EnsureHealthView(db *sql.DB) error {
	if err := EnsureHeartbeatTable(db); err != nil {
		return err
	}
	if err := ensureDeadLetterTable(db); err != nil {
		return err
	}
	_, err := db.Exec(`
		CREATE OR REPLACE VIEW indexer_health AS
		SELECT
			agg.latest_block_height,
			agg.last_update,
			agg.tracked_contracts,
			agg.total_logs,
			hb.last_poll_at AS last_poll,
			EXTRACT(EPOCH FROM NOW() - hb.last_poll_at)::bigint AS seconds_since_poll,
			hb.mongo_head_block,
			hb.mongo_head_time,
			hb.last_error,
			hb.last_error_at,
			CASE
				WHEN hb.last_poll_at IS NULL THEN 'starting'
				WHEN NOW() - hb.last_poll_at > INTERVAL '10 minutes' THEN 'stale'
				WHEN NOW() - hb.mongo_head_time > INTERVAL '10 minutes' THEN 'node_behind'
				WHEN EXISTS (SELECT 1 FROM indexer_dead_letters) THEN 'degraded'
				ELSE 'ok'
			END AS status
		FROM (
			SELECT
				COALESCE(MAX(block_height), 0) AS latest_block_height,
				COALESCE(MAX(ts), NOW()) AS last_update,
				COUNT(DISTINCT contract_address) AS tracked_contracts,
				COUNT(*) AS total_logs
			FROM contract_logs
		) agg
		LEFT JOIN indexer_heartbeat hb ON hb.id = 1
	`)
	if err != nil {
		return fmt.Errorf("failed to create indexer_health view: %w", err)
	}
	log.Println("[health] created/updated indexer_health view")
	return nil
}

// EnsureHeartbeatTable creates the single-row table the poll loop writes to.
func EnsureHeartbeatTable(db *sql.DB) error {
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS indexer_heartbeat (
			id INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			last_poll_at TIMESTAMPTZ,
			mongo_head_block BIGINT,
			mongo_head_time TIMESTAMPTZ,
			last_error TEXT,
			last_error_at TIMESTAMPTZ
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create indexer_heartbeat table: %w", err)
	}
	return nil
}

// RecordPoll marks a poll cycle that completed without errors.
// headTime is MongoDB's newest Hive block timestamp (UTC, RFC3339 without zone).
func RecordPoll(db *sql.DB, headBlock uint64, headTime string) {
	_, err := db.Exec(`
		INSERT INTO indexer_heartbeat (id, last_poll_at, mongo_head_block, mongo_head_time)
		VALUES (1, NOW(), $1, ($2::timestamp AT TIME ZONE 'UTC'))
		ON CONFLICT (id) DO UPDATE SET
			last_poll_at = EXCLUDED.last_poll_at,
			mongo_head_block = EXCLUDED.mongo_head_block,
			mongo_head_time = EXCLUDED.mongo_head_time`,
		headBlock, headTime)
	if err != nil {
		log.Printf("[health] failed to record poll: %v", err)
	}
}

// RecordPollError stores the latest poll error without advancing last_poll_at,
// so a persistent failure turns the health status to 'stale'.
func RecordPollError(db *sql.DB, pollErr error) {
	_, err := db.Exec(`
		INSERT INTO indexer_heartbeat (id, last_error, last_error_at)
		VALUES (1, $1, NOW())
		ON CONFLICT (id) DO UPDATE SET
			last_error = EXCLUDED.last_error,
			last_error_at = EXCLUDED.last_error_at`,
		pollErr.Error())
	if err != nil {
		log.Printf("[health] failed to record poll error: %v", err)
	}
}
