# tgbox

[![CI](https://github.com/mr-dariush/tgbox/actions/workflows/ci.yml/badge.svg)](https://github.com/mr-dariush/tgbox/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/mr-dariush/tgbox.svg)](https://pkg.go.dev/github.com/mr-dariush/tgbox)

`tgbox` is a Go framework for Telegram bots and MTProto userbots built on [gotd/td](https://github.com/gotd/td). It manages the update pipeline, PTS/QTS gap recovery, sharded dispatch, conversational state, keyboard encoding, and transport profiles inside a single client lifecycle.

Requires **Go 1.27.5** or later.

## Installation

```bash
go get github.com/mr-dariush/tgbox@latest
```

## Quick Start

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/mr-dariush/tgbox"
	"github.com/mr-dariush/tgbox/filter"
)

func main() {
	client, err := tgbox.New("mybot",
		tgbox.WithAppID(123456),
		tgbox.WithAppHash("your_app_hash"),
		tgbox.WithBotToken("your_bot_token"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			log.Printf("close client: %v", err)
		}
	}()

	client.OnMessage(filter.Command("start"), func(ctx *tgbox.Context, upd *tgbox.Update) error {
		peer, err := ctx.CurrentPeer()
		if err != nil {
			return err
		}
		_, err = client.Chat().ReplyText(ctx.Context(), peer, upd.Message.ID, "Ready.")
		return err
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := client.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
```

A complete controller example with dependency injection and stateful registration is in [`examples/bot/main.go`](./examples/bot/main.go).

## Routing, Middleware, and State

Handlers implement `tgbox.Handler` (`func(ctx *tgbox.Context, update *tgbox.Update) error`) and register onto any `tgbox.Registrar`. You can attach handlers directly on `*tgbox.Client`, group them as a `Plugin` (`client.Install`), or wire them with explicit dependencies through a `Controller` (`client.RegisterController`).

- **Parametric commands (`OnCommand`)** compile into a Radix Tree (`internal/router`). Patterns such as `/ban_{user_id}_{duration}` populate `ctx.Param("user_id")` and `ctx.Param("duration")`, and trailing raw arguments on static commands are exposed via `ctx.Param("args")`. Bot mentions (`/start@bot_name`) are stripped when `Self()` matches.
- **Priority groups (`InGroup`)** run in ascending order. Built-in command routes sit in group `-100` and state routes in `-90`. Returning `nil` finishes the current group and moves to the next; `tgbox.ErrContinueGroups` keeps scanning the current group; `tgbox.ErrEndGroups` stops evaluation across remaining groups.
- **Middlewares and filters**: `WithLocalMiddlewares` wraps individual handlers (`tgbox.Recover` and `tgbox.Logger` are included). Package `filter` provides `Private`, `Group`, `Incoming`, `Command`, and `State`, composable with `And`, `Or`, and `Not`.
- **Conversational FSM (`StateManager`)** stores per-`(chatID, userID)` state with optional TTLs. The default backend is an in-memory map with lazy eviction and a 15-minute reaper; pass `tgbox.WithFSMStorage` for a shared store such as `store/redis`. When a basic group migrates to a supergroup (`KindChatMigrateTo`), `Client` moves the sender's active state to the new channel ID.

## Update Ingestion and Sync Pipeline

`tgbox` separates MTProto socket reads from handler execution so slow handlers do not stall protocol acknowledgments:

1. **Ring buffer (`internal/disruptor`)**: incoming updates enter a 65,536-slot (`1 << 16`) cache-line-padded `RingBuffer`. When the buffer fills, `Sequencer.Next` applies backpressure until consumer slots open up.
2. **State vector and gap repair (`internal/syncstate`)**: `StateVector` tracks `PTS`, `QTS`, `Date`, and `Seq` atomically and flushes checkpoints every 50 ms through `CheckpointFlusher`. Out-of-order updates buffer in `GapBuffer` (50 ms short-gap timer, 700 ms max-gap escalation, 20-update ceiling) before `DifferenceFetcher` calls `updates.getDifference` under `singleflight` coalescing.
3. **Channel sync pool (`internal/channelpool`)**: per-channel gaps and `UpdateChannelTooLong` events queue into a priority heap (`TierActive` vs `TierBacklog`) drained by 8 to 16 workers with `FLOOD_WAIT` jitter backoff.
4. **Overflow fallback (`handleUpdatesTooLong`)**: on `updatesTooLong` or `PERSISTENT_TIMESTAMP_INVALID`, the client resets to `updates.getState`, marks dialogs incomplete (`SetDialogNotLoaded`), and fetches the latest 50 messages per active dialog via `messages.getHistory`.
5. **Sharded dispatch (`internal/dispatcher`)**: updates hash by `ChatID` (falling back to `SenderID`) across `runtime.NumCPU() * 16` worker shards (`WithWorkers` overrides the count). Each shard preserves per-chat FIFO order with a 1,024-slot primary channel and a 10,000-slot elastic overflow slice, while `ContextPool` recycles request contexts and entity maps.

On the outbound path, `BoundedFloodWaiter` retries `FLOOD_WAIT` responses up to 5 times (capped at 60 s wait) and `OutgoingInterceptor` attaches OpenTelemetry spans while injecting synthetic updates (`Update.IsOutgoing == true`) for messages sent by the client itself.

## Network Profiles and Proxies

`tgbox.WithNetworkProfile` configures transport framing, socket buffer sizes, TCP keep-alive, media pool limits, fuzzy heartbeats, and Perfect Forward Secrecy (PFS):

| Profile | Transport | Socket Tuning | Keep-Alive | PFS |
|---|---|---|---|---|
| `network.NewAndroidProfile()` | Abridged (Obfuscated2) | OS auto-tuned (`0` / `0`), 15 m TCP keep-alive | 900 s ± 15 s jitter | Enabled (24 h temp keys) |
| `network.NewAndroidFakeTLSProfile()` | FakeTLS over PaddedIntermediate | Same as `AndroidProfile` | 900 s ± 15 s jitter | Enabled (24 h temp keys) |
| `network.NewDesktopProfile()` | Abridged + initial TCP segmentation | 256 KB read / 512 KB write, 60 s TCP keep-alive | 60 s ± 5 s jitter | Disabled |

When a profile sets a non-zero `PingInterval`, `internal/clock.Interceptor` suppresses `gotd`'s fixed 1-minute ping loop and `internal/keepalive.Engine` schedules jittered pings when traffic is idle. `client.Suspend()` and `client.Resume()` block new dials and close active sockets through `network.GatedDialer`.

Proxies are configured with `WithProxy(rawURL, fallback)`, `WithSOCKS5`, or `WithHTTPProxy`. Setting `fallback` to `true` logs a warning and falls back to direct dialing on proxy failure. Handshake fields (`WithDeviceModel`, `WithSystemVersion`, `WithAppVersion`, `WithLangPack`, `WithLangCode`, `WithSystemLangCode`, `WithInitParams`) pass straight to `telegram.DeviceConfig`. For TLS handshakes, `network.BuildClientHelloSpec` supplies uTLS `ClientHelloSpec` templates for `network.PlatformAndroid` and `network.PlatformDesktop`.

## Keyboards, Headless Auth, and Storage

Package `keyboard` provides typed builders (`NewInlineBuilder`, `NewReplyBuilder`, `NewRemoveKeyboard`), action helpers (`Callback`, `URL`, `WebApp`, `Pay`, `RequestUsers`, `RequestGroup`, `RequestChannel`), and button styles (`Primary`, `Danger`, `Success`, `Icon`). `TranslateReplyMarkup` validates button actions before encoding to MTProto.

Package `auth` provides `HeadlessFSM`, which drives OTP entry, 2FA SRP passwords, Terms of Service acceptance, and sign-up over typed channels (`chan<- Event`, `<-chan Action`) with configurable deadlines and retry counts.

By default, `tgbox` stores sessions, peers, and sync state in local `bbolt` files (`<appName>.session.db`, `<appName>.peers.db`, `<appName>.state.db`). For clustered deployments, `store/redis.NewStore(client, prefix)` implements `tgbox.MultiTenantSessionStorage`, `tgbox.Locker` (Lua-checked `SET NX` locks), `fsm.Storage`, `fsm.ExpirationWatcher` (`__keyevent@*__:expired`), and `syncstate.StateStorage`.

## Diagnostics and Metrics

`tgbox.WithProfiler(tgbox.ProfilerConfig{...})` starts a goroutine leak watchdog and an optional HTTP server serving:

- `/debug/pprof/` (standard profiles plus `/debug/pprof/goroutineleak`)
- `/metrics` in Prometheus text format (`tgbox_ringbuffer_capacity_used`, `tgbox_updates_dropped_total`, `tgbox_resync_events_total`, `tgbox_resync_duration_seconds`, `tgbox_ringbuffer_publish_contention_total`, `tgbox_shard_queue_overflow_total`)

## Package Layout

```text
tgbox/
├── auth/          Headless channel-driven MTProto authentication FSM
├── examples/      Sample bot binary (examples/bot)
├── filter/        Composable update predicates
├── internal/      Disruptor, sharded dispatcher, syncstate, channelpool, keepalive, router, bbolt storage
├── keyboard/      Fluent inline and reply keyboard builders + MTProto adapter
├── network/       Transport profiles, segmented/gated dialers, Obfuscated2, uTLS specs, BufferPool
└── store/redis/   Multi-tenant session, FSM, syncstate, and distributed lock store
```

## Development

```bash
make setup       # Install pinned golangci-lint, govulncheck, gofumpt into .bin and activate .githooks
make check       # Run tidy check, golangci-lint, go test -race, and govulncheck
make bench       # Run package benchmarks with allocation stats
```

See [CONTRIBUTING.md](./CONTRIBUTING.md) for concurrency rules and commit conventions, and [SECURITY.md](./SECURITY.md) for reporting vulnerabilities.

## License

[MIT](./LICENSE)