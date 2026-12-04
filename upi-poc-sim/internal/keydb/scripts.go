package keydb

import (
	"embed"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/*.lua
var luaFS embed.FS

// ScriptOutcome represents the parsed result returned by KeyDB Lua scripts.
type ScriptOutcome struct {
	Code   string // OK, FENCED, DUPLICATE, LIMIT_EXCEEDED, ALREADY_RELEASED, BAD_STATE, APPLIED
	Detail string // existing state or generated seq string
}

// Scripts holds preloaded go-redis Script handles backed by embedded Lua files.
type Scripts struct {
	Reserve     *redis.Script
	Transition  *redis.Script
	Release     *redis.Script
	ApplyCredit *redis.Script
}

// LoadScripts reads embedded Lua scripts and prepares redis.Script instances.
func LoadScripts() (*Scripts, error) {
	load := func(name string) (*redis.Script, error) {
		raw, err := luaFS.ReadFile("lua/" + name)
		if err != nil {
			return nil, fmt.Errorf("read embedded lua %s: %w", name, err)
		}
		return redis.NewScript(string(raw)), nil
	}
	res, err := load("reserve.lua")
	if err != nil {
		return nil, err
	}
	tr, err := load("transition.lua")
	if err != nil {
		return nil, err
	}
	rel, err := load("release.lua")
	if err != nil {
		return nil, err
	}
	app, err := load("apply_credit.lua")
	if err != nil {
		return nil, err
	}
	return &Scripts{
		Reserve:     res,
		Transition:  tr,
		Release:     rel,
		ApplyCredit: app,
	}, nil
}

func parseScriptOutcome(res any) (ScriptOutcome, error) {
	slice, ok := res.([]any)
	if !ok || len(slice) == 0 {
		return ScriptOutcome{}, fmt.Errorf("unexpected script return %T: %v", res, res)
	}
	code := fmt.Sprint(slice[0])
	var detail string
	if len(slice) > 1 && slice[1] != nil {
		detail = fmt.Sprint(slice[1])
	}
	return ScriptOutcome{Code: code, Detail: detail}, nil
}

func boolArg(v bool) string {
	if v {
		return "1"
	}
	return "0"
}

// Key builders matching the KeyDB keyspace specification.
func KeyNetDebit(bank string) string    { return "nd:" + bank }
func KeyCap(bank string) string         { return "cap:" + bank }
func KeyEpoch(bank string) string       { return "epoch:" + bank }
func KeySeq(bank string) string         { return "seq:" + bank }
func KeyTxn(txnID string) string        { return "txn:" + txnID }
func KeyApplied(txnID string) string    { return "applied:" + txnID }
func KeyInflight(bank string) string    { return "inflight:" + bank }
func KeyOutbox(dc string) string        { return "outbox:" + dc }
func KeyProbe(srcDC, seq string) string { return "probe:" + srcDC + ":" + seq }
func KeyAck(dstDC, srcDC, seq string) string {
	return "ack:" + dstDC + ":" + srcDC + ":" + seq
}

func joinStates(states []string) string {
	return strings.Join(states, ",")
}
