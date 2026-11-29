package main

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sllt/tao/actor"
)

const mailboxCap = 4096

type tellAdd struct{ v uint64 }
type askAdd struct{ v uint64 }
type askStr struct{ s string }
type hopMsg struct{ rem uint64 }
type setNextMsg struct{ next actor.PID }
type setDoneMsg struct{ done chan struct{} }
type timerTick struct{}

func newCounterFactory(target uint64, done chan struct{}) actor.Factory {
	return func() actor.Behavior {
		var count uint64
		doneCh := done
		return actor.FromFunc(func(a *actor.Actor, msg any) error {
			switch m := msg.(type) {
			case tellAdd:
				count += m.v
				if target > 0 && count >= target && doneCh != nil {
					close(doneCh)
					doneCh = nil
				}
			case askAdd:
				count += m.v
				_ = a.Reply(count)
			case askStr:
				_ = a.Reply(m.s)
			}
			return nil
		})()
	}
}

func newRelayFactory() actor.Factory {
	return func() actor.Behavior {
		var next actor.PID
		var done chan struct{}
		return actor.FromFunc(func(a *actor.Actor, msg any) error {
			switch m := msg.(type) {
			case setNextMsg:
				next = m.next
				_ = a.Reply(struct{}{})
			case setDoneMsg:
				done = m.done
				_ = a.Reply(struct{}{})
			case hopMsg:
				if m.rem == 0 {
					if done != nil {
						close(done)
						done = nil
					}
				} else {
					_ = a.Send(next, hopMsg{rem: m.rem - 1})
				}
			}
			return nil
		})()
	}
}

type forwardAsk struct {
	v   uint64
	def actor.DeferredReply
}

func newForwardProxyFactory(backend actor.PID) actor.Factory {
	return func() actor.Behavior {
		return actor.FromFunc(func(a *actor.Actor, msg any) error {
			if m, ok := msg.(askAdd); ok {
				def := a.Defer()
				_ = a.Send(backend, forwardAsk{v: m.v, def: def})
			}
			return nil
		})()
	}
}

func newForwardBackendFactory() actor.Factory {
	return func() actor.Behavior {
		var count uint64
		return actor.FromFunc(func(a *actor.Actor, msg any) error {
			if m, ok := msg.(forwardAsk); ok {
				count += m.v
				_ = m.def.Reply(count)
			}
			return nil
		})()
	}
}

func newIdleTimerFactory() actor.Factory {
	return func() actor.Behavior {
		return actor.FromFunc(func(a *actor.Actor, msg any) error {
			if _, ok := msg.(actor.Started); ok {
				_, _ = a.SendAfter(60*time.Second, timerTick{})
			}
			return nil
		})()
	}
}

func mustNode(name string, maxActors int) *actor.Node {
	n, err := actor.NewNode(actor.NodeOptions{
		Name:        name,
		MaxActors:   maxActors,
		MailboxSize: mailboxCap,
	})
	if err != nil {
		panic(err)
	}
	return n
}

func fmtRate(ops uint64, d time.Duration) string {
	secs := d.Seconds()
	if secs < 1e-9 {
		secs = 1e-9
	}
	mops := (float64(ops) / secs) / 1e6
	if mops >= 1.0 {
		return fmt.Sprintf("%7.2f M/s", mops)
	}
	return fmt.Sprintf("%7.1f K/s", (float64(ops)/secs)/1e3)
}

func readVmRSSKB() uint64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				v, _ := strconv.ParseUint(f[1], 10, 64)
				return v
			}
		}
	}
	return 0
}

func main() {
	runtime.GOMAXPROCS(4)
	only := ""
	for i := 0; i+1 < len(os.Args); i++ {
		if os.Args[i] == "--only" {
			only = os.Args[i+1]
		}
	}
	ctx := context.Background()

	if only == "s12" {
		const n = 100_000
		rss0 := readVmRSSKB()
		t0 := time.Now()
		node := mustNode("go_s12", 120_000)
		for i := 0; i < n; i++ {
			if _, err := node.Spawn(newIdleTimerFactory(), actor.WithMailboxSize(4)); err != nil {
				panic(err)
			}
		}
		d := time.Since(t0)
		runtime.GC()
		rss1 := readVmRSSKB()
		var delta uint64
		if rss1 > rss0 {
			delta = rss1 - rss0
		}
		fmt.Printf("  Go Tao (v0.4.0) 100k Timer : spawn=%v | VmRSS delta=%d kB (%.1f MiB) | ~%d B/actor | goroutines=%d\n",
			d, delta, float64(delta)/1024.0, (delta*1024)/n, runtime.NumGoroutine())
		_ = node.Stop(ctx)
		return
	}

	fmt.Println("=== Go Tao (github.com/sllt/tao/actor v0.4.0, GOMAXPROCS=4) ===")

	// S01: 1P1C Tell
	{
		const n = 1_000_000
		node := mustNode("go_s01", 1024)
		done := make(chan struct{})
		pid, err := node.Spawn(newCounterFactory(n, done), actor.WithMailboxSize(mailboxCap))
		if err != nil {
			panic(err)
		}
		t0 := time.Now()
		for i := 0; i < n; i++ {
			for node.Send(pid, tellAdd{v: 1}) != nil {
				runtime.Gosched()
			}
		}
		<-done
		d := time.Since(t0)
		fmt.Printf("  S01 Tell 1P1C   : %s (%v)\n", fmtRate(n, d), d)
		_ = node.Stop(ctx)
	}

	// S02: 1P1C Ask
	{
		const n = 200_000
		node := mustNode("go_s02", 1024)
		pid, err := node.Spawn(newCounterFactory(0, nil), actor.WithMailboxSize(mailboxCap))
		if err != nil {
			panic(err)
		}
		for i := 0; i < 2000; i++ {
			_, _ = actor.Call[uint64](ctx, node, pid, askAdd{v: 1})
		}
		lats := make([]int64, n)
		t0 := time.Now()
		for i := 0; i < n; i++ {
			s := time.Now()
			if _, err := actor.Call[uint64](ctx, node, pid, askAdd{v: 1}); err != nil {
				panic(err)
			}
			lats[i] = time.Since(s).Nanoseconds()
		}
		d := time.Since(t0)
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		fmt.Printf("  S02 Ask  1P1C   : %s | p50=%5dns p99=%6dns p99.9=%7dns\n",
			fmtRate(n, d), lats[n/2], lats[(n*99)/100], lats[(n*999)/1000])
		_ = node.Stop(ctx)
	}

	// S03: String Ask
	{
		const n = 100_000
		node := mustNode("go_s03", 1024)
		pid, _ := node.Spawn(newCounterFactory(0, nil), actor.WithMailboxSize(mailboxCap))
		s := "taozi_sbo_24b_payload"
		for i := 0; i < 1000; i++ {
			s, _ = actor.Call[string](ctx, node, pid, askStr{s: s})
		}
		t0 := time.Now()
		for i := 0; i < n; i++ {
			res, err := actor.Call[string](ctx, node, pid, askStr{s: s})
			if err != nil {
				panic(err)
			}
			s = res
		}
		d := time.Since(t0)
		fmt.Printf("  S03 Ask String  : %s (%v)\n", fmtRate(n, d), d)
		_ = node.Stop(ctx)
	}

	// S04: PingPong
	{
		const hops = 500_000
		node := mustNode("go_s04", 1024)
		a, _ := node.Spawn(newRelayFactory(), actor.WithMailboxSize(64))
		b, _ := node.Spawn(newRelayFactory(), actor.WithMailboxSize(64))
		_, _ = actor.Call[struct{}](ctx, node, a, setNextMsg{next: b})
		_, _ = actor.Call[struct{}](ctx, node, b, setNextMsg{next: a})
		done := make(chan struct{})
		_, _ = actor.Call[struct{}](ctx, node, a, setDoneMsg{done: done})
		t0 := time.Now()
		_ = node.Send(a, hopMsg{rem: hops})
		<-done
		d := time.Since(t0)
		fmt.Printf("  S04 PingPong    : %s (%v)\n", fmtRate(hops, d), d)
		_ = node.Stop(ctx)
	}

	// S05: ThreadRing (503 actors, 503k hops)
	{
		const ring = 503
		const hops = 503 * 1000
		node := mustNode("go_s05", 1024)
		nodes := make([]actor.PID, ring)
		for i := 0; i < ring; i++ {
			nodes[i], _ = node.Spawn(newRelayFactory(), actor.WithMailboxSize(16))
		}
		for i := 0; i < ring; i++ {
			_, _ = actor.Call[struct{}](ctx, node, nodes[i], setNextMsg{next: nodes[(i+1)%ring]})
		}
		done := make(chan struct{})
		_, _ = actor.Call[struct{}](ctx, node, nodes[0], setDoneMsg{done: done})
		t0 := time.Now()
		_ = node.Send(nodes[0], hopMsg{rem: hops})
		<-done
		d := time.Since(t0)
		fmt.Printf("  S05 ThreadRing  : %s (%v)\n", fmtRate(hops, d), d)
		_ = node.Stop(ctx)
	}

	// S06: 4P1C Fan-In
	{
		const prods = 4
		const perProd = 250_000
		const total = prods * perProd
		node := mustNode("go_s06", 1024)
		done := make(chan struct{})
		pid, _ := node.Spawn(newCounterFactory(total, done), actor.WithMailboxSize(mailboxCap))
		t0 := time.Now()
		var wg sync.WaitGroup
		for p := 0; p < prods; p++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < perProd; i++ {
					for node.Send(pid, tellAdd{v: 1}) != nil {
						runtime.Gosched()
					}
				}
			}()
		}
		wg.Wait()
		<-done
		d := time.Since(t0)
		fmt.Printf("  S06 Fan-In 4P1C : %s (%v)\n", fmtRate(total, d), d)
		_ = node.Stop(ctx)
	}

	// S07: 1P16C Fan-Out
	{
		const actors = 16
		const perActor = 62_500
		const total = actors * perActor
		node := mustNode("go_s07", 1024)
		pids := make([]actor.PID, actors)
		dones := make([]chan struct{}, actors)
		for i := 0; i < actors; i++ {
			ch := make(chan struct{})
			dones[i] = ch
			pids[i], _ = node.Spawn(newCounterFactory(perActor, ch), actor.WithMailboxSize(mailboxCap))
		}
		t0 := time.Now()
		for j := 0; j < perActor; j++ {
			for i := 0; i < actors; i++ {
				for node.Send(pids[i], tellAdd{v: 1}) != nil {
					runtime.Gosched()
				}
			}
		}
		for _, ch := range dones {
			<-ch
		}
		d := time.Since(t0)
		fmt.Printf("  S07 Fan-Out 16C : %s (%v)\n", fmtRate(total, d), d)
		_ = node.Stop(ctx)
	}

	// S08: 4x4 Parallel Ask
	{
		const workers = 4
		const perWorker = 100_000
		const total = workers * perWorker
		node := mustNode("go_s08", 1024)
		pids := make([]actor.PID, workers)
		for i := 0; i < workers; i++ {
			pids[i], _ = node.Spawn(newCounterFactory(0, nil), actor.WithMailboxSize(mailboxCap))
		}
		t0 := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			pid := pids[i]
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < perWorker; j++ {
					if _, err := actor.Call[uint64](ctx, node, pid, askAdd{v: 1}); err != nil {
						panic(err)
					}
				}
			}()
		}
		wg.Wait()
		d := time.Since(t0)
		fmt.Printf("  S08 Ask 4x4     : %s (%v)\n", fmtRate(total, d), d)
		_ = node.Stop(ctx)
	}

	// S09: Proxy Forward Chain (Defer)
	{
		const n = 100_000
		node := mustNode("go_s09", 1024)
		backend, _ := node.Spawn(newForwardBackendFactory(), actor.WithMailboxSize(mailboxCap))
		proxy, _ := node.Spawn(newForwardProxyFactory(backend), actor.WithMailboxSize(mailboxCap))
		for i := 0; i < 1000; i++ {
			_, _ = actor.Call[uint64](ctx, node, proxy, askAdd{v: 1})
		}
		t0 := time.Now()
		for i := 0; i < n; i++ {
			if _, err := actor.Call[uint64](ctx, node, proxy, askAdd{v: 1}); err != nil {
				panic(err)
			}
		}
		d := time.Since(t0)
		fmt.Printf("  S09 Proxy Fwd   : %s (%v)\n", fmtRate(n, d), d)
		_ = node.Stop(ctx)
	}

	// S10: Spawn+Stop Churn
	{
		const n = 20_000
		node := mustNode("go_s10", 30_000)
		t0 := time.Now()
		pids := make([]actor.PID, n)
		for i := 0; i < n; i++ {
			pids[i], _ = node.Spawn(newCounterFactory(0, nil), actor.WithMailboxSize(8))
		}
		for i := 0; i < n; i++ {
			_ = node.StopActor(ctx, pids[i])
		}
		_ = node.Stop(ctx)
		d := time.Since(t0)
		fmt.Printf("  S10 Spawn+Stop  : %s (%v)\n", fmtRate(n, d), d)
	}
}
