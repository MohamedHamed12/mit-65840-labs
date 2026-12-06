package lock

import (
	"testing"

	"6.5840/kvsrv1"
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
)

// Model a lost successful Put reply at the Clerk interface.
type ambiguousPutClerk struct {
	kvtest.IKVClerk
}

func (ck ambiguousPutClerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	err := ck.IKVClerk.Put(key, value, version)
	if err == rpc.OK {
		return rpc.ErrMaybe
	}
	return err
}

func TestLockAmbiguousPut(t *testing.T) {
	ts := kvsrv.MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("Recover lock ownership after ambiguous Put results")

	ck := ts.MakeClerk()
	lk := MakeLock(ambiguousPutClerk{ck}, "lock")
	other := MakeLock(ts.MakeClerk(), "lock")

	for i := 0; i < 2; i++ {
		lk.Acquire()
		if value, version, err := ck.Get("lock"); err != rpc.OK || value != lk.owner || version != rpc.Tversion(4*i+1) {
			t.Fatalf("acquire: got (%q, %d, %v)", value, version, err)
		}

		lk.Release()
		if value, version, err := ck.Get("lock"); err != rpc.OK || value != "" || version != rpc.Tversion(4*i+2) {
			t.Fatalf("release: got (%q, %d, %v)", value, version, err)
		}

		other.Acquire()
		other.Release()
	}
}
