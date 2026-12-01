package kvsrv

import (
	"testing"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
)

// Concurrent clients cannot tell whether a lost Put reply hides their
// own successful write or a conflicting write by another client.
func TestPutConcurrentUnreliable(t *testing.T) {
	ts := MakeTestKV(t, false)
	defer ts.Cleanup()

	ts.Begin("Many clients putting to the same key over an unreliable network")

	rs := ts.SpawnClientsAndWait(10, time.Second, func(me int, ck kvtest.IKVClerk, done chan struct{}) kvtest.ClntRes {
		return ts.OneClientPut(me, ck, []string{"k"}, done)
	})

	var nok, nmaybe int
	for _, r := range rs {
		nok += r.Nok
		nmaybe += r.Nmaybe
	}

	var entry kvtest.EntryV
	version := ts.GetJson(ts.MakeClerk(), "k", -1, &entry)
	if version < rpc.Tversion(nok) || version > rpc.Tversion(nok+nmaybe) {
		t.Fatalf("version %d outside [%d, %d] (OK=%d, ErrMaybe=%d)", version, nok, nok+nmaybe, nok, nmaybe)
	}

	ts.CheckPorcupineT(10 * time.Second)
}
