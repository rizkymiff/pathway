package pathway

import (
	"testing"
	"time"
)

func TestEdgeQueue_BlockAndDrain(t *testing.T) {
	q := newEdgeQueue[int](2, Block)
	abort := make(chan struct{})

	if dropped, ok := q.Push(1, abort); dropped || !ok {
		t.Fatalf("push 1: want (false, true), got (%v, %v)", dropped, ok)
	}
	if dropped, ok := q.Push(2, abort); dropped || !ok {
		t.Fatalf("push 2: want (false, true), got (%v, %v)", dropped, ok)
	}
	if q.Len() != 2 {
		t.Fatalf("len: want 2, got %d", q.Len())
	}

	pushed3 := make(chan struct{})
	go func() {
		if dropped, ok := q.Push(3, abort); dropped || !ok {
			t.Errorf("push 3: want (false, true), got (%v, %v)", dropped, ok)
		}
		close(pushed3)
	}()

	select {
	case <-pushed3:
		t.Fatal("push 3 should block while queue is full")
	case <-time.After(20 * time.Millisecond):
	}

	v, _, ok := q.Pop(abort)
	if !ok || v != 1 {
		t.Fatalf("pop 1: want (1, true), got (%d, %v)", v, ok)
	}

	select {
	case <-pushed3:
	case <-time.After(time.Second):
		t.Fatal("push 3 did not unblock after pop")
	}

	q.Close()

	var rest []int
	for {
		val, _, ok := q.Pop(abort)
		if !ok {
			break
		}
		rest = append(rest, val)
	}
	if len(rest) != 2 || rest[0] != 2 || rest[1] != 3 {
		t.Fatalf("drained items: want [2 3], got %v", rest)
	}
}

func TestEdgeQueue_UnbufferedBlock(t *testing.T) {
	q := newEdgeQueue[int](0, Block)
	abort := make(chan struct{})

	done := make(chan struct{})
	go func() {
		defer close(done)
		if dropped, ok := q.Push(42, abort); dropped || !ok {
			t.Errorf("unbuffered push: want (false, true), got (%v, %v)", dropped, ok)
		}
		q.Close()
	}()

	v, depth, ok := q.Pop(abort)
	if !ok || v != 42 || depth != 0 {
		t.Fatalf("unbuffered pop: want (42, 0, true), got (%d, %d, %v)", v, depth, ok)
	}
	<-done

	if _, _, ok := q.Pop(abort); ok {
		t.Fatal("expected Pop after Close to return ok=false")
	}
}

func TestEdgeQueue_DropOldest(t *testing.T) {
	q := newEdgeQueue[int](2, DropOldest)
	abort := make(chan struct{})

	q.Push(1, abort)
	q.Push(2, abort)
	dropped, ok := q.Push(3, abort)
	if !dropped || !ok {
		t.Fatalf("push 3: want (true, true), got (%v, %v)", dropped, ok)
	}
	q.Close()

	var got []int
	for {
		v, _, ok := q.Pop(abort)
		if !ok {
			break
		}
		got = append(got, v)
	}
	if len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Fatalf("drop oldest: want [2 3], got %v", got)
	}
}

func TestEdgeQueue_DropNewest(t *testing.T) {
	q := newEdgeQueue[int](2, DropNewest)
	abort := make(chan struct{})

	q.Push(1, abort)
	q.Push(2, abort)
	dropped, ok := q.Push(3, abort)
	if !dropped || !ok {
		t.Fatalf("push 3: want (true, true), got (%v, %v)", dropped, ok)
	}
	q.Close()

	var got []int
	for {
		v, _, ok := q.Pop(abort)
		if !ok {
			break
		}
		got = append(got, v)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("drop newest: want [1 2], got %v", got)
	}
}

func TestEdgeQueue_AbortUnblocks(t *testing.T) {
	q := newEdgeQueue[int](1, Block)
	abort := make(chan struct{})
	q.Push(1, abort)

	pushDone := make(chan bool, 1)
	go func() {
		_, ok := q.Push(2, abort)
		pushDone <- ok
	}()

	q2 := newEdgeQueue[int](1, Block)
	popDone := make(chan bool, 1)
	go func() {
		_, _, ok := q2.Pop(abort)
		popDone <- ok
	}()

	time.Sleep(15 * time.Millisecond)
	close(abort)

	if ok := <-pushDone; ok {
		t.Fatal("expected blocked Push to return ok=false on abort")
	}
	if ok := <-popDone; ok {
		t.Fatal("expected blocked Pop to return ok=false on abort")
	}
}

func TestEdgeQueue_MultiProducerNotFullCascade(t *testing.T) {
	q := newEdgeQueue[int](2, Block)
	abort := make(chan struct{})

	q.Push(1, abort)
	q.Push(2, abort)

	// Block two producers while queue is full.
	p1Done := make(chan struct{})
	p2Done := make(chan struct{})
	go func() {
		q.Push(3, abort)
		close(p1Done)
	}()
	go func() {
		q.Push(4, abort)
		close(p2Done)
	}()

	time.Sleep(15 * time.Millisecond)

	// Pop both items rapidly so notFull signals coalesce into a single buffered token.
	q.Pop(abort)
	q.Pop(abort)

	// Both producers must unblock without requiring a 3rd Pop.
	timeout := time.After(300 * time.Millisecond)
	for _, ch := range []chan struct{}{p1Done, p2Done} {
		select {
		case <-ch:
		case <-timeout:
			close(abort)
			t.Fatal("second blocked producer stalled due to missed notFull cascade wakeup")
		}
	}
}
