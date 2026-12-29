# storebot

The collector behind Libra: it drains the Midgar ledger's sale queue, polls App
Store Connect's reviews and every storefront's star ratings, sweeps Apple's daily
SALES report and audits which apps reach the ledger, and writes all of it into
the activity feed Libra and rc-tui read. Since 2026-11-15 it sends nothing to
Telegram on its own: Libra is the business tracker. Its bot token still carries
`libra watch`'s moments (`storebot.py --send`) and rounds' sanctioned watches.

**Live sales** — every App Store record sends its Server Notifications to the
Midgar ledger, which queues each sale; storebot drains the queue every 30
minutes (Libra tells a sale itself, seconds after it, so nobody waits for this)
and writes per-sale detail into the feed: product, price, buyer's country, plus
tags:

- `🆕` new subscriber / one-time purchase, `🔁` renewal, `🌱` trial → paid
- `🐣 first-ever` the app's first-ever sale, `🌅 1st today` first of the day

```
🆕 🐣 first-ever 🌅 1st today 🇫🇮 App of the Dead · Greek Guides: +€2.99
🌱 🔁 🇺🇸 Helia · Pro (Monthly): +$9.99
```

A sale is written once per App Store transaction id. The first drain
acknowledges the queued backlog without writing it. Which apps have ever sold is
seeded once from Apple's SALES reports (yearly back to 2019, then monthly and
daily) and keyed by short app name, so "Flaccy – Lossless FLAC Player" and
"Flaccy: FLAC Music Player" are one app. Refunds are tracked silently.

**Next-day sales**: the App Store SALES report is checked once a day (default
09:00, retried until Apple publishes it) and writes what the ledger could not:
paid downloads, and in-app purchases of any app whose notifications do not
reach the ledger.

**App reviews**: App Store Connect customerReviews polled every 10 min; every
new written review goes into the feed (any star level). Apple lists one a day
or more after it was written (27 to 37 hours for the nine of autumn 2026), and
nothing here can shorten that. Stars-only ratings are invisible there, so the
same tick also diffs per-storefront rating counts (public iTunes lookup, the
ASC API exposes none) and writes the remainder in the same moment the total
rises. Apple's cache keeps each lookup address for a day, so every request
carries a number of its own; without it a rating showed up to a day late. The
stars come from the ratings of each star on the app's own store page when it
agrees with the lookup, so several new ratings at once are told one by one;
otherwise from the storefront average when exactly one is new. First run
baselines silently, so history never replays. The lookup's count can still
wobble (Apple re-tallies), so counts are diffed against a high-water baseline:
a lower read is absorbed and logged, never written twice. On upgrade from a
pre-watermark state, each watermark seeds provisionally: the first read above
the old count is held one sweep. A written review whose rating was already told
takes its place in the feed, and one the counts have not caught up with uses up
the next new rating of its storefront for three days, never longer.

**Changed ratings**: a review keeps its id and date when its author edits it, so
every poll brings the stars and words in the feed up to date and notes other
stars as a change. A rating without words is only a count and an average, so an
average that moves while the count stands still is one that was changed; it is
noted at once when the app's store page shows the same stars, else once it has
read the same for an hour (a day when it only goes back to the value just left,
which a stale cache serves too).
The stars before and after are named when one answer fits the average. A review
and the average it moved are one change, whichever arrives first. They go into
the feed as `changes` (`from`, `to`, `by`, `at`; `exact` is false when the change
is from before storebot was looking), and Libra lists them under Changed.

**Platforms**: every review and rating says where it was left. The lookup is
asked for each store on its own: the iPhone and the iPad share one pool of
stars (`ios`), the Mac and Apple TV have their own (`mac`, `tv`), read in turn
so each comes up every 20 minutes, and an app's total adds them up. App Store Connect names no platform on a review but lists
the reviews of each version, and a version is of one platform, so storebot asks
an app's versions from the newest back until one claims it. An empty platform
means none did; a missing one is asked again at the next poll.

**No doubles**: sales are collapsed by App Store transaction id, a review
by its App Store Connect id and by its content (so a review Apple re-imports
under a new id after an app transfer is still written once), an app
the ledger reports live is skipped by the daily sweep. A second storebot
process refuses to start.

**Buttons**: other programs send through this bot's token and may put inline
buttons under their messages. Telegram lets one process poll a bot, so
storebot receives the taps and hands each one to the program named before the
first colon of the button's data: `rounds:...` runs `rounds callback` with the
callback query as JSON on stdin, and that program answers the tap itself. A
tap nothing handles is answered with a notice.

**Coverage audit**: every 6h storebot lists the App Store apps that can take
money (any IAP or subscription group) but whose notifications do not reach the
ledger, and writes the list into the feed as `unwired`; Libra shows each app on
it as something that needs the founder. `/coverage` runs it on demand.

**Activity feed**: writes `~/.local/state/storebot/feed.json` (mode 600) and a
60-second `feed.alive` heartbeat for Libra and rc-tui: accepted sales, reviews,
rating-only events, every app's star rating (in all and by platform) and the coverage list. On first creation it seeds all
available written reviews, one all-time rating total per app, 14 days of paid
App Store sales rows as `backfilled` history. Stars-only ratings are aggregate storefront counts, not
individual Apple events, so they appear as an app total. rc-tui reads this file
locally and makes no additional API calls.

Commands: `/status`, `/coverage`, `/help`.

## Install

```sh
./install.sh                                  # symlink service + template secrets.env
# fill ~/.config/storebot/secrets.env
systemctl --user enable --now storebot
```

Config is read from `~/.config/storebot/secrets.env` (bot-specific:
`STOREBOT_SALES_SECONDS`, `STOREBOT_REVIEW_SECONDS`, `STOREBOT_LEDGER_URL`,
`STOREBOT_LEDGER_SECRET`, `STOREBOT_LEDGER_APP_ID`, `STOREBOT_DIGEST_HOUR`,
`STOREBOT_VENDOR`) and `~/.config/midgar/credentials.env` (the App Store
Connect key: `ASC_KEY_ID`, `ASC_ISSUER_ID`, `ASC_PRIVATE_KEY_PATH`). Both files are
parsed by the bot itself, so `export KEY=value`, quotes and inline comments
all work.

## Checks

```sh
python3 storebot.py --selftest     # validate the App Store Connect and ledger data layer
python3 storebot.py --send "test"  # send one raw message
```

## License

GPL-3.0
