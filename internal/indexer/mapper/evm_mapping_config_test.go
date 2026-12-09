package mapper

import (
	"path/filepath"
	"testing"

	"github.com/tibfox/magi-mongo-indexer/internal/indexer/parser"
	"github.com/tibfox/magi-mongo-indexer/internal/indexer/types"
)

// The EVM bridge's deposit log had no mapping at all, so the events existed on
// chain while clients asking for evm_mapping_deposit_events got
// "field not found in type: 'query_root'". These pin the config that fixes it,
// loaded from the real events directory rather than a fixture, so a typo in
// the YAML (or an anchor the loader does not expand) fails here.

func loadEvmDepositMapping(t *testing.T) types.EventMapping {
	t.Helper()
	mf, err := LoadMappings(filepath.Join("..", "..", "config", "events"))
	if err != nil {
		t.Fatalf("LoadMappings: %v", err)
	}
	const mainnetBridge = "vsc1BqoXD32CWWx9UBfh18TnN7Es85RBut2Uhr"
	for _, c := range mf.Contracts {
		if c.Address != mainnetBridge {
			continue
		}
		for _, e := range c.Events {
			if e.LogType == "map" && e.Table == "evm_mapping_deposit_events" {
				return e
			}
		}
	}
	t.Fatalf("no evm_mapping_deposit_events mapping for %s", mainnetBridge)
	return types.EventMapping{}
}

func TestEvmBridgeMappingIsLoadedForBothNetworks(t *testing.T) {
	mf, err := LoadMappings(filepath.Join("..", "..", "config", "events"))
	if err != nil {
		t.Fatalf("LoadMappings: %v", err)
	}
	// The testnet bridge reuses the mainnet block through a YAML anchor; if the
	// loader ever stops expanding aliases, its event list comes back empty.
	want := map[string]bool{
		"vsc1BqoXD32CWWx9UBfh18TnN7Es85RBut2Uhr": false, // mainnet
		"vsc1Bo8h3TMFAYX5rkgCeauXFywZGiMbUftQL2": false, // testnet (Sepolia)
	}
	for _, c := range mf.Contracts {
		if _, ok := want[c.Address]; !ok {
			continue
		}
		for _, e := range c.Events {
			if e.Table == "evm_mapping_deposit_events" {
				want[c.Address] = true
			}
		}
	}
	for addr, found := range want {
		if !found {
			t.Errorf("no evm deposit mapping loaded for bridge %s", addr)
		}
	}
}

func TestEvmDepositAmountIsTextSoWeiStaysExact(t *testing.T) {
	// A `numeric` column goes through float64, which holds integers exactly
	// only below 2^53 (~9.0e15). ETH amounts are in wei, so anything from
	// ~0.009 ETH up would be stored rounded.
	m := loadEvmDepositMapping(t)
	if got := m.Schema["amount"]; got != "string" {
		t.Fatalf("amount must stay text to keep wei exact, got %q", got)
	}
	const wei = "1234567890123456789" // 1.2345… ETH, far past 2^53
	out := parser.ParseLog(m, "map|t=hive:tibfox|f=0xabc|a="+wei+"|as=eth|bn=26591891|ti=53")
	if out["amount"] != wei {
		t.Errorf("amount round-tripped lossily: got %v, want %s", out["amount"], wei)
	}
}

func TestEvmDepositLogParsesTheShippedLayout(t *testing.T) {
	m := loadEvmDepositMapping(t)
	// Verbatim from mainnet block 112117220.
	out := parser.ParseLog(m,
		"map|t=hive:forykw|f=0xb05db4650b90afd4dda1611b317df3972a899e5a"+
			"|a=20000000000000000|as=eth|bn=26526865|ti=152")

	for col, want := range map[string]any{
		"recipient":   "hive:forykw",
		"sender":      "0xb05db4650b90afd4dda1611b317df3972a899e5a",
		"amount":      "20000000000000000",
		"asset":       "eth",
		"l1_block":    float64(26526865),
		"l1_tx_index": float64(152),
	} {
		if out[col] != want {
			t.Errorf("%s: got %v (%T), want %v", col, out[col], out[col], want)
		}
	}
	// No swap marker on the shipped 7-part layout.
	if v, ok := out["swapped"]; ok && v != nil && v != float64(0) {
		t.Errorf("swapped should be unset on a plain deposit, got %v", v)
	}
}

func TestEvmDepositLogParsesAUsdcDeposit(t *testing.T) {
	m := loadEvmDepositMapping(t)
	// Verbatim from mainnet block 112293420 — a did:pkh recipient, 50 USDC.
	out := parser.ParseLog(m,
		"map|t=did:pkh:eip155:1:0x29cC7850195feb0A3DdDF1923E903040d6704bCA"+
			"|f=0x29cc7850195feb0a3dddf1923e903040d6704bca"+
			"|a=50000000|as=usdc|bn=26572630|ti=341")

	if out["recipient"] != "did:pkh:eip155:1:0x29cC7850195feb0A3DdDF1923E903040d6704bCA" {
		t.Errorf("recipient: got %v", out["recipient"])
	}
	if out["asset"] != "usdc" || out["amount"] != "50000000" {
		t.Errorf("asset/amount: got %v / %v", out["asset"], out["amount"])
	}
}

func TestEvmDepositLogParsesTheSwapRoutedLayout(t *testing.T) {
	// A deposit routed into a DEX swap adds `sw=1`: `amount`/`asset` are then
	// what was paid in on Ethereum and `recipient` is who the swap paid out to.
	m := loadEvmDepositMapping(t)
	out := parser.ParseLog(m,
		"map|t=hive:tibfox|f=0x42d6781528dd894a9536862ec6fb039d55e262ba"+
			"|a=1100000000000000|as=eth|bn=26591891|ti=53|sw=1")

	if out["recipient"] != "hive:tibfox" {
		t.Errorf("recipient: got %v", out["recipient"])
	}
	if out["amount"] != "1100000000000000" || out["asset"] != "eth" {
		t.Errorf("deposit side: got %v / %v", out["amount"], out["asset"])
	}
	if out["l1_block"] != float64(26591891) || out["l1_tx_index"] != float64(53) {
		t.Errorf("l1 position: got %v / %v", out["l1_block"], out["l1_tx_index"])
	}
	if out["swapped"] != float64(1) {
		t.Errorf("swapped: got %v, want 1", out["swapped"])
	}
}
