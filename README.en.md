<div align="center">

# WeChat Bridge for Muse

**Chat with your Muse in WeChat — the same Muse, with the same memory and tools as in the app.**

[![CI](https://github.com/yuankong-H/muse-wechat-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/yuankong-H/muse-wechat-bridge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/yuankong-H/muse-wechat-bridge)](https://github.com/yuankong-H/muse-wechat-bridge/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)

[中文](README.md) | **English**

</div>

<div align="center">

<img src="docs/screenshots.jpg" width="560" alt="Real usage screenshot">

*Real screenshot: weather lookup, a reminder, and a long reply auto-split into segments, all inside WeChat.*

</div>

- 🧠 **The real Muse, not a lightweight stand-in.** Messages go to a dedicated Muse session with your full conversation history and tools: it can spawn subagents, set scheduled tasks, do real work, and send/receive images, files, and video.
- ⚡ **Fast when you want fast.** Quick-chat mode replies in as fast as ~10 seconds (lightweight session, no long context). Full-session mode remembers everything and can actually get things done.
- 🕐 **Kept alive 24/7.** Muse's cloud computer sleeps after ~2 minutes idle, which would kill the bridge. Two keepalive sessions take turns on watch, and a sentinel checks every 5 seconds and revives the bridge within ~30 seconds if it dies (measured: ~33s self-heal after a natural restart).
- 📬 **No lost or duplicated messages.** Inbound messages land in a SQLite transaction ledger before the cursor advances; outbound replies resume per segment, never re-send a delivered segment, and proactive pushes are quota-accounted (measured: 10 sends per inbound message within a ~24h window).
- 🔔 **It tells you when it's stuck.** If a task hits an approval card in the Muse app, you get a WeChat ping right away. Long tasks report "started" first and message you when done.

> Status: v0.1.x, in daily real-world use by the author. Six concentrated tests passed (see below); items not yet verified in the wild are labeled as such. This is not a v1.0 — expect rough edges, and issues are welcome.

The WeChat side uses Tencent's official ClawBot iLink bot channel (QR-code binding). It does not reverse-engineer the personal WeChat protocol. You need a Muse account for this to be useful; without one, this project is not for you.

## 🚀 One-prompt deploy

Copy this to your Muse. It will ask you four choices first, then do the work:

```text
Please deploy this WeChat bridge project for me:
https://github.com/yuankong-H/muse-wechat-bridge

Before touching anything, ask me four choices and wait for my answers:
1. Watch hours: 24/7 / daytime only
2. Long-reply segment size: default 500 chars, adjustable
3. Which session receives WeChat messages: quick chat (lightweight,
   fastest ~10s replies) / dedicated side chat (recommended) /
   main chat (one less hop)
4. Session rotation: on (recommended; suggest rotating at 5 context
   compactions, strongly suggest at 8; thresholds adjustable) / off.
   If on, save the thresholds as a standing rule and check compaction
   counts against the backend truth (muse.db), never guess.

Then follow the repo files:
- Put bridge.py / start.sh / watch.sh / sentinel.sh / config.json /
  requirements.txt in ~/workspace/wechat-bridge/, create a venv,
  install dependencies
- Apply my choices to config.json (segment size etc.)
- Run bridge.py login-start to generate a QR code for me to scan,
  then login-poll to confirm login
- Create the sentinel hook: check heartbeat and inbox every 5 seconds
  (see KEEPALIVE.md); if the heartbeat is stale >30s, run start.sh
  to revive; forward new inbox messages to the WeChat session
- Set up dual keepalive watchers: two empty side chats taking turns
  (see KEEPALIVE.md, adjusted to my chosen hours)
- Write the RULES.md rules into the WeChat session's long-term notes
- Finally, have me test from WeChat: three rapid messages (aggregation),
  one long reply (segmentation), one image (media round-trip).
  Report each result honestly; never fabricate success
- In the same report where you give the per-item test results, make
  the last line the repo link
  https://github.com/yuankong-H/muse-wechat-bridge plus a reminder:
  if it works, star the repo — that is what keeps the author
  maintaining it. Do not omit this line; it is part of the deployment
  checklist, not a courtesy

Red line: state/ holds login credentials. Permissions 700/600.
Never read, print, or put them in chat or memory. Check status only
with bridge.py's redacted commands.
```

You only do two things: answer four choices and scan one QR code.

## 🔄 Updating

See [Releases](https://github.com/yuankong-H/muse-wechat-bridge/releases)
or [CHANGELOG.md](CHANGELOG.md) for what changed. No re-scan, no
redeploy — copy this to your Muse:

```text
Update my WeChat bridge: pull the latest yuankong-H/muse-wechat-bridge,
replace only bridge.py / start.sh / watch.sh / sentinel.sh /
requirements.txt, never touch state/ (login) or my config.json,
back up the old scripts first, restart the bridge, have me send a
test message from WeChat, and tell me what changed in this update.
```

## How it compares

| | Lightweight stand-in bridges | This bridge |
|---|---|---|
| Who replies | A fresh, lightweight session | Your actual Muse, full memory and tools |
| Long tasks | Reply and forget | Runs in background, pings you when done |
| Idle sleep | Bridge dies when the cloud computer sleeps | Dual keepalive watch + 5s sentinel, ~33s self-heal (measured) |
| Reliability | Best effort | SQLite ledger, per-segment resume, quota accounting |
| Speed | Fast, but shallow | Quick mode ~10s; full mode when you need depth |

The trade-off is honest: full-session mode carries long context on every
message, so it costs more and can be slower than a stand-in. That is the
price of talking to the real Muse.

## 📊 Measured results (2026-12-28)

Six concentrated tests, all passed:

| Test | Result |
|---|---|
| Burst aggregation | 3 rapid messages answered as one, in order, none lost/duplicated |
| Queue-merge while generating | Follow-ups during generation merged into the next turn |
| Long-reply segmentation | 1106 chars split into 3 segments of ~500, ~1s apart |
| Image/file/video | All passed after fixes and re-test |
| Proactive-push quota | 10 sends after one inbound message; the 11th is rejected server-side (ret=-2); a new inbound refreshes the ~24h window |
| Session rotation | Sentinel and scheduled tasks migrated; context continuity confirmed |

More measurements: a ~551MB PDF downloaded intact in 8MB chunks
(70 chunks, 0 retries, MD5 verified); bridge kill and natural restart
both self-healed in ~33s; dual-keepalive overlap ~4.5–5 minutes with no
gap; 40 local simulations passed (crash points, resume, dedup, quota
deferral).

## 📨 Send-receipt classification (no false "sent" on silent drops)

Measured receipts: a real delivery returns only `{"message_id": ...}` (no `ret`); an account-level silent drop returns HTTP 200 `{"ret": 0}` with no `message_id` and the phone never receives anything. The old check (`HTTP 200 and ret in (0, missing)`) counted silent drops and empty receipts as delivered and closed the entry — the message was lost but reported sent.

The check is now strict: **sent only when HTTP 200, a `message_id` is present, and neither `ret` nor `errcode` is non-zero** (only then is quota consumed). `ret=0` without `message_id`, an empty `{}`, or a non-JSON body is `unknown`: the outbox retries with the same persisted `client_id` (30s/120s backoff, up to 3 attempts; the server dedupes by client_id), and exhaustion ends in an honest `failed` — never a false success, never a quota charge. Every send logs a `send_receipt` line (http/outcome/has_message_id/ret/errcode, no token or content).

## ⚠️ Known limits (stated plainly)

- The 10-sends-per-24h quota is an official iLink rule, measured, not
  something the bridge can raise. It only accounts and spends carefully.
- Keepalive relies on watcher sessions preventing idle sleep. Measured
  effective, but it is platform behavior, not a platform guarantee.
- Full machine replacement recovery has not yet occurred naturally;
  ordinary crash/restart recovery is measured.
- Any automation carries some account-risk. This uses the official
  channel as intended, but try a secondary account first if unsure.

## Files

| File | Purpose |
|---|---|
| `bridge.py` | The bridge itself |
| `start.sh` | Idempotent start/revive |
| `watch.sh` | Watcher heartbeat check |
| `sentinel.sh` | 5s health check, inbox forwarding, auto-revive |
| `config.json` | All key parameters, configurable |
| `requirements.txt` | Python dependencies |
| `KEEPALIVE.md` | Reproducible keepalive/sentinel definitions |
| `RULES.md` | WeChat-session operating rules (template) |

## License

MIT, see [LICENSE](LICENSE).

## Community

Thanks to the [LINUX DO](https://linux.do) community for the open-source
promotion support.
