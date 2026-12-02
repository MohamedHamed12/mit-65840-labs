package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck       kvtest.IKVClerk
	lockname string
	owner    string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	return &Lock{
		ck:       ck,
		lockname: lockname,
		owner:    kvtest.RandValue(16),
	}
}

func (lk *Lock) Acquire() {
	for {
		value, version, err := lk.ck.Get(lk.lockname)
		if err == rpc.ErrNoKey {
			version = 0
		}
		if err == rpc.ErrNoKey || (err == rpc.OK && value == "") {
			switch lk.ck.Put(lk.lockname, lk.owner, version) {
			case rpc.OK:
				return
			case rpc.ErrMaybe:
				value, _, err := lk.ck.Get(lk.lockname)
				if err == rpc.OK && value == lk.owner {
					return
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	for {
		value, version, err := lk.ck.Get(lk.lockname)
		if err == rpc.ErrNoKey || (err == rpc.OK && value != lk.owner) {
			return
		}
		if err == rpc.OK && lk.ck.Put(lk.lockname, "", version) == rpc.OK {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
