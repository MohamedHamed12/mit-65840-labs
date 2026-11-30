package kvsrv

import (
	//"log"
	"testing"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
)

// Test Put with a single client and a reliable network
func TestReliablePut(t *testing.T) {
	const Val = "6.5840"
	const Ver = 0

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("One client and reliable Put")

	ck := ts.MakeClerk()
	if err := ck.Put("k", Val, Ver); err != rpc.OK {
		t.Fatalf("Put err %v", err)
	}

	if val, ver, err := ck.Get("k"); err != rpc.OK {
		t.Fatalf("Get err %v; expected OK", err)
	} else if val != Val {
		t.Fatalf("Get value err %v; expected %v", val, Val)
	} else if ver != Ver+1 {
		t.Fatalf("Get wrong version %v; expected %v", ver, Ver+1)
	}

	if err := ck.Put("k", Val, 0); err != rpc.ErrVersion {
		t.Fatalf("expected Put to fail with ErrVersion; got err=%v", err)
	}

	if err := ck.Put("y", Val, rpc.Tversion(1)); err != rpc.ErrNoKey {
		t.Fatalf("expected Put to fail with ErrNoKey; got err=%v", err)
	}

	if _, _, err := ck.Get("y"); err != rpc.ErrNoKey {
		t.Fatalf("expected Get to fail with ErrNoKey; got err=%v", err)
	}
}

// Two clients using the same version must not both succeed.
func TestConcurrentSameVersionPut(t *testing.T) {
	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("Two clients putting with the same version")

	ck := ts.MakeClerk()
	if err := ck.Put("k", "initial", 0); err != rpc.OK {
		t.Fatalf("initial Put err %v", err)
	}

	clients := []kvtest.IKVClerk{ts.MakeClerk(), ts.MakeClerk()}
	values := []string{"A", "B"}
	start := make(chan struct{})
	type putResult struct {
		value string
		err   rpc.Err
	}
	results := make(chan putResult, len(clients))

	for i, client := range clients {
		go func(client kvtest.IKVClerk, value string) {
			<-start
			results <- putResult{value: value, err: client.Put("k", value, 1)}
		}(client, values[i])
	}

	close(start)

	var winner string
	successes := 0
	for i := 0; i < len(clients); i++ {
		result := <-results
		switch result.err {
		case rpc.OK:
			successes++
			winner = result.value
		case rpc.ErrVersion:
		default:
			t.Fatalf("unexpected Put error %v", result.err)
		}
	}

	if successes != 1 {
		t.Fatalf("expected exactly one successful Put, got %d", successes)
	}

	value, version, err := ck.Get("k")
	if err != rpc.OK {
		t.Fatalf("Get err %v", err)
	}
	if value != winner || version != 2 {
		t.Fatalf("Get returned (%q, %d), expected (%q, 2)", value, version, winner)
	}
}

// Many clients putting on same key.
func TestPutConcurrentReliable(t *testing.T) {
	const (
		PORCUPINETIME = 10 * time.Second
		NCLNT         = 10
		NSEC          = 1
	)

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	ts.Begin("Test: many clients racing to put values to the same key")

	rs := ts.SpawnClientsAndWait(NCLNT, NSEC*time.Second, func(me int, ck kvtest.IKVClerk, done chan struct{}) kvtest.ClntRes {
		return ts.OneClientPut(me, ck, []string{"k"}, done)
	})
	ck := ts.MakeClerk()
	ts.CheckPutConcurrent(ck, "k", rs, &kvtest.ClntRes{}, ts.IsReliable())
	ts.CheckPorcupineT(PORCUPINETIME)
}

// Check if memory used on server is reasonable
func TestMemPutManyClientsReliable(t *testing.T) {
	const (
		NCLIENT = 20_000
		MEM     = 1000
	)

	ts := MakeTestKV(t, true)
	defer ts.Cleanup()

	v := kvtest.RandValue(MEM)

	cks := make([]kvtest.IKVClerk, NCLIENT)
	for i, _ := range cks {
		cks[i] = ts.MakeClerk()
	}

	// force allocation of ends for server in each client
	for i := 0; i < NCLIENT; i++ {
		if err := cks[i].Put("k", "", 1); err != rpc.ErrNoKey {
			t.Fatalf("Put failed %v", err)
		}
	}

	ts.Begin("Test: memory use many put clients")

	// allow threads started by labrpc to start
	time.Sleep(1 * time.Second)

	m0 := ts.Config.Group(0).MemSize()

	for i := 0; i < NCLIENT; i++ {
		if err := cks[i].Put("k", v, rpc.Tversion(i)); err != rpc.OK {
			t.Fatalf("Put failed %v", err)
		}
	}

	m1 := ts.Config.Group(0).MemSize()
	f := (float64(m1) - float64(m0)) / NCLIENT
	if m1 > m0+(NCLIENT*10) {
		t.Fatalf("error: server using too much memory %d %d (%.2f byte per client)\n", m0, m1, f)
	}
}

// Test with one client and unreliable network. If Clerk.Put returns
// ErrMaybe, the Put must have happened, since the test uses only one
// client.
func TestUnreliableNet(t *testing.T) {
	const NTRY = 100

	ts := MakeTestKV(t, false)
	defer ts.Cleanup()

	ts.Begin("One client")

	ck := ts.MakeClerk()

	retried := false
	for try := 0; try < NTRY; try++ {
		for i := 0; true; i++ {
			if err := ts.PutJson(ck, "k", i, rpc.Tversion(try), 0); err != rpc.ErrMaybe {
				if i > 0 && err != rpc.ErrVersion {
					t.Fatalf("Put shouldn't have happen more than once %v", err)
				}
				break
			}
			// Try put again; it should fail with ErrVersion
			retried = true
		}
		v := 0
		if ver := ts.GetJson(ck, "k", 0, &v); ver != rpc.Tversion(try+1) {
			t.Fatalf("Wrong version %d expect %d", ver, try+1)
		}
		if v != 0 {
			t.Fatalf("Wrong value %d expect %d", v, 0)
		}
	}
	if !retried {
		t.Fatalf("Clerk.Put never returned ErrMaybe")
	}

	ts.CheckPorcupine()
}
