//! Inbound dedup and freshness filtering: the gateway is STATELESS.
//!
//! Some XMPP servers re-deliver their whole "undelivered"
//! inbox on every session establish — including after an in-run network
//! reconnect. The handler-side seen-ids list is a stopgap; the gateway
//! itself must dedupe. This module implements the agreed
//! policy with NO persistent state — two in-memory facts per daemon run:
//!
//! - `started_at` (daemon startup, fixed for the process lifetime): a
//!   message carrying an explicit timestamp (XEP-0203 `<delay/>`, stamped
//!   by the server when it stored the message) older than this is never
//!   delivered. Messages sent while the daemon was not running are lost
//!   BY DESIGN — if the agent does not ack a message, it was lost and
//!   must be re-sent; there is no "maybe the daemon will see it later"
//!   ambiguity.
//! - a single "last delivered message" watermark (SENDER + stanza id +
//!   effective time): a message from the SAME sender repeating the last
//!   delivered id, or stamped older than the watermark's time, is a
//!   replay of something already delivered this run — dropped. The
//!   sender is part of the identity because XMPP stanza ids are NOT
//!   globally unique: simple numeric ids ("28374") are common and
//!   different senders collide on them routinely; an id-only rule would
//!   silently drop a live message from user B whose id happened to match
//!   the last delivery to user A. This is the clear logic path for the
//!   no-restart case (network disconnect, server comes back, replays):
//!   the daemon knows in memory what the last delivered message was,
//!   with nothing on disk.
//!
//! Drops never move the watermark — a replay storm cannot advance it.
//! Unstamped messages (most live chat carries no `<delay/>`) cannot be
//! aged; only the id check applies to them. Servers that stamp nothing
//! replay such messages every time; the handler-side dedup remains
//! the backstop for that residue.
//!
//! Accepted imperfections (the idea is statelessness and simplicity, not
//! perfect queue fidelity): out-of-order delivery of genuinely new
//! stamped messages can be dropped as stale (server replay bursts arrive
//! shuffled); clock skew between daemon and server can flip either
//! decision. A sliding forgiveness window and/or a bounded recent-id list
//! are the known fixes — BACKLOG, only if they bite.
//!
//! Pure logic — no XMPP/tokio dependencies, so the whole module is
//! unit-testable without a server (AGENTS.md rule).

use chrono::{DateTime, Utc};

/// Why an incoming message was not delivered to `in/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// Carries an explicit timestamp older than daemon startup: sent
    /// while the daemon was not running (or before this run). Lost by
    /// design — re-send to deliver.
    PredatesStartup,
    /// Same sender + stanza id as the last delivered message: the server
    /// replayed it. (Different senders sharing an id is NOT a duplicate —
    /// stanza ids are not globally unique.)
    DuplicateId,
    /// Explicitly timestamped older than the last delivered message: a
    /// replay of something already delivered this run (or a genuinely new
    /// message delivered out of order — accepted imperfection, module
    /// docs).
    Stale,
}

/// In-memory inbound filter. One per daemon run; never persisted,
/// never recovered — that is the point (stateless gateway).
#[derive(Debug)]
pub struct InboundFilter {
    /// Daemon startup time. Messages stamped before this are never
    /// delivered.
    started_at: DateTime<Utc>,
    /// (bare JID, stanza id) of the last delivered message that carried
    /// both. Empty/absent values never participate.
    last_sender_id: Option<(String, String)>,
    /// Effective time of the last delivered message: its XEP-0203 stamp
    /// if it carried one, else the receipt time.
    last_stamp: Option<DateTime<Utc>>,
}

impl InboundFilter {
    /// Create a filter for a daemon run starting at `started_at`.
    pub fn new(started_at: DateTime<Utc>) -> Self {
        Self {
            started_at,
            last_sender_id: None,
            last_stamp: None,
        }
    }

    /// Decide whether a message should be delivered, and — on delivery —
    /// advance the watermark.
    ///
    /// `from` is the sender's bare JID as the daemon wrote it (`None`
    /// when the stanza carries no from — server broadcasts; those are
    /// id-uncheckable like empty ids); `id` is the stanza id (`None`
    /// when the message carries none); `stamp` is the message's XEP-0203
    /// delay stamp (`None` when unstamped); `received` is the daemon's
    /// clock at receipt, used as the effective time of unstamped messages
    /// (best available estimate).
    ///
    /// Returns `None` to deliver (watermark advanced to this message) or
    /// `Some(reason)` to drop (watermark untouched).
    pub fn check(
        &mut self,
        from: Option<&str>,
        id: Option<&str>,
        stamp: Option<DateTime<Utc>>,
        received: DateTime<Utc>,
    ) -> Option<DropReason> {
        // (1) Explicitly stamped before daemon startup: sent while the
        //     daemon was not running. Never delivered, by design.
        if stamp.is_some_and(|stamp| stamp < self.started_at) {
            return Some(DropReason::PredatesStartup);
        }
        // (2) Same SENDER + stanza id as the last delivered message:
        //     replay. Empty senders/ids are "cannot tell" (legacy wrote
        //     empty strings for absent values) and never match. An
        //     id-less delivery does not clear the watermark's identity —
        //     keep matching against the last KNOWN (sender, id).
        let from = from.map(str::trim).filter(|s| !s.is_empty());
        let id = id.map(str::trim).filter(|s| !s.is_empty());
        if from.is_some()
            && id.is_some()
            && Some((from.unwrap().to_string(), id.unwrap().to_string())) == self.last_sender_id
        {
            return Some(DropReason::DuplicateId);
        }
        // (3) Stamped older than the last delivered message: already
        //     delivered this run. STRICTLY older — equal stamps (same
        //     second) still deliver, so same-second out-of-order pairs
        //     are not lost to this rule.
        if stamp.is_some_and(|stamp| self.last_stamp.is_some_and(|last| stamp < last)) {
            return Some(DropReason::Stale);
        }
        // Deliver: advance the watermark (identity only when both parts
        // are known; the time always advances).
        if let (Some(from), Some(id)) = (from, id) {
            self.last_sender_id = Some((from.to_string(), id.to_string()));
        }
        self.last_stamp = Some(stamp.unwrap_or(received));
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALICE: &str = "alice@example.com";
    const BOB: &str = "bob@example.net";

    fn at(minutes_ago: i64) -> DateTime<Utc> {
        Utc::now() - chrono::Duration::minutes(minutes_ago)
    }

    fn filter_started(minutes_ago: i64) -> InboundFilter {
        InboundFilter::new(at(minutes_ago))
    }

    #[test]
    fn first_message_is_delivered() {
        let mut f = filter_started(30);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
    }

    #[test]
    fn stamp_before_startup_is_dropped() {
        // The restart-replay case: everything the server
        // re-delivers that was sent before this daemon run started.
        let mut f = filter_started(30);
        assert_eq!(
            f.check(Some(ALICE), Some("42"), Some(at(60)), at(0)),
            Some(DropReason::PredatesStartup)
        );
        // And a whole inbox of them — all rejected, watermark untouched.
        for id in ["a", "b", "c", "d", "e"] {
            assert_eq!(
                f.check(Some(ALICE), Some(id), Some(at(1440)), at(0)),
                Some(DropReason::PredatesStartup)
            );
        }
    }

    #[test]
    fn stamp_equal_to_startup_is_delivered() {
        // Boundary: the cutoff is strict — stamped AT startup still
        // delivers (only strictly older is rejected).
        let started = at(30);
        let mut f = InboundFilter::new(started);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(started), at(0)), None);
    }

    #[test]
    fn duplicate_of_last_sender_id_is_dropped() {
        let mut f = filter_started(30);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
        // Same sender + id replayed with an older stamp: the identity
        // rule fires (checked before the stamp rule).
        assert_eq!(
            f.check(Some(ALICE), Some("42"), Some(at(10)), at(0)),
            Some(DropReason::DuplicateId)
        );
        // Same sender + id replayed with the SAME stamp: still a
        // duplicate.
        assert_eq!(
            f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)),
            Some(DropReason::DuplicateId)
        );
    }

    #[test]
    fn same_id_from_different_sender_is_not_a_duplicate() {
        // Stanza ids are not globally unique: numeric ids like "42"
        // recur across senders. Bob's live message carrying Alice's
        // last id must deliver (the old id-only rule dropped it).
        let mut f = filter_started(30);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
        assert_eq!(
            f.check(Some(BOB), Some("42"), Some(at(4)), at(0)),
            None,
            "different sender with the same stanza id is not a replay"
        );
        // ...and the watermark now tracks BOB+42: BOB replaying his own
        // 42 is a duplicate. (Alice's original 42 identity was displaced
        // by Bob's newer delivery — the known single-watermark trade-off,
        // module docs: replays older than the watermark are caught by the
        // Stale rule instead.)
        assert_eq!(
            f.check(Some(BOB), Some("42"), Some(at(3)), at(0)),
            Some(DropReason::DuplicateId)
        );
    }

    #[test]
    fn stamped_older_than_watermark_is_dropped() {
        let mut f = filter_started(30);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
        // Different id, but stamped before the last delivery: replay of
        // something already delivered this run.
        assert_eq!(
            f.check(Some(ALICE), Some("43"), Some(at(10)), at(0)),
            Some(DropReason::Stale)
        );
        // Equal stamp is NOT stale (strictly-older rule; same-second
        // out-of-order pairs survive).
        assert_eq!(f.check(Some(ALICE), Some("44"), Some(at(5)), at(0)), None);
        // Genuinely newer: delivered.
        assert_eq!(f.check(Some(ALICE), Some("45"), Some(at(1)), at(0)), None);
    }

    #[test]
    fn unstamped_messages_are_identity_checked_only() {
        let mut f = filter_started(30);
        // No stamp: cannot be aged, but a new id delivers. The watermark
        // ages by receipt time.
        assert_eq!(f.check(Some(ALICE), Some("42"), None, at(0)), None);
        // Same sender + id: duplicate.
        assert_eq!(
            f.check(Some(ALICE), Some("42"), None, at(1)),
            Some(DropReason::DuplicateId)
        );
        // Unstamped messages cannot trip the stamp rules at all: a
        // stamped message older than the receipt-aged watermark IS
        // stale (accepted imperfection — module docs).
        assert_eq!(
            f.check(Some(ALICE), Some("43"), Some(at(10)), at(2)),
            Some(DropReason::Stale)
        );
    }

    #[test]
    fn empty_id_or_sender_never_matches() {
        let mut f = filter_started(30);
        // An id-less message delivers and must NOT clear the last known
        // identity.
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
        assert_eq!(f.check(Some(ALICE), None, Some(at(4)), at(0)), None);
        // Empty strings are "cannot tell": never a duplicate.
        assert_eq!(f.check(Some(ALICE), Some(""), Some(at(3)), at(0)), None);
        assert_eq!(
            f.check(Some(""), Some("42"), Some(at(2)), at(0)),
            None,
            "empty sender is cannot-tell, so id 42 does not match"
        );
        // The last known identity still matches once a full sender+id
        // delivery happens.
        assert_eq!(f.check(Some(ALICE), Some("99"), Some(at(1)), at(0)), None);
        assert_eq!(
            f.check(Some(ALICE), Some("99"), Some(at(0)), at(0)),
            Some(DropReason::DuplicateId)
        );
    }

    #[test]
    fn drops_do_not_advance_the_watermark() {
        let mut f = filter_started(30);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
        // A drop (stale replay) must not move the watermark: a replay
        // storm interleaved with real messages cannot mask the real ones.
        assert_eq!(
            f.check(Some(ALICE), Some("43"), Some(at(10)), at(0)),
            Some(DropReason::Stale)
        );
        // The watermark is still "ALICE+42 @ 5min ago": a replay of 42
        // is a duplicate, and something newer than 42 still delivers.
        assert_eq!(
            f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)),
            Some(DropReason::DuplicateId)
        );
        assert_eq!(f.check(Some(ALICE), Some("44"), Some(at(4)), at(0)), None);
    }

    #[test]
    fn startup_cutoff_survives_deliveries() {
        // The startup rule is independent of the watermark: even after
        // deliveries, a pre-startup stamp is rejected.
        let mut f = filter_started(30);
        assert_eq!(f.check(Some(ALICE), Some("42"), Some(at(5)), at(0)), None);
        assert_eq!(
            f.check(Some(ALICE), Some("43"), Some(at(45)), at(0)),
            Some(DropReason::PredatesStartup)
        );
    }
}
