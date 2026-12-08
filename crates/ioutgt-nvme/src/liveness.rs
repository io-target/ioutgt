//! Controller liveness: keep-alive, traffic-based keep-alive (TBKAS) and
//! the controller-gone fan-out, behind one tick that every queue of every
//! transport runs.
//!
//! A controller's queues live on different threads. They meet in the
//! controller's shared [`Liveness`](ioutgt_core::registry::Liveness), in
//! the registry: its live KATO, a "saw traffic" mark and a "gone" flag.
//! Each queue's transport calls [`ConnCtx::liveness_tick`] every
//! [`ConnCtx::liveness_interval`], passing whether the queue took commands
//! since the last tick
//! ([`SlotArray::take_activity`](ioutgt_core::slotq::SlotArray::take_activity)),
//! and closes the queue on any verdict but [`Verdict::Alive`]:
//!
//! ```text
//! IO queue tick                      Liveness       admin queue tick
//!   activity? ── mark_traffic() ──►  traffic  ──►   take_traffic()? → heard now
//!                                                   silent > 2×KATO + tick?
//!   gone? → ControllerGone      ◄──  gone     ◄──     → mark_gone(), KeepAliveExpired
//! ```
//!
//! - **Keep-alive.** The admin tick expires the controller once the host
//!   has been silent for 2×KATO + one tick, counted from the last admin
//!   command or the last IO traffic it took; deliberately longer than
//!   nvmet's 1×KATO. KATO 0 disables it. The KATO is granted in whole
//!   seconds, rounded up, as nvmet grants it ([`granted_kato_ms`]).
//! - **TBKAS.** IO traffic counts as being heard from, so a busy host may
//!   stop sending Keep Alive commands (`CTRATT.TBKAS`, nvmet's
//!   `reset_tbkas`). An IO tick publishes at most one relaxed store;
//!   nothing here runs per command (a shared flag written per command
//!   would bounce its cacheline between the IO and admin threads).
//! - **Fan-out.** The controller is gone once its admin queue closes or
//!   its keep-alive expires ([`ConnCtx::close`], the admin tick), or it
//!   leaves the registry ([`ConnCtx::retire`]). Every IO queue's next tick
//!   then returns [`Verdict::ControllerGone`], as nvmet's controller
//!   teardown takes all its queues down.
//!
//! **A KATO change is followed by a grace of one [`TICK_MAX`].** A tick
//! sleeps for an interval derived from the KATO at the time it went to
//! sleep, at most [`TICK_MAX`]. When Set Features lowers the KATO (0 → 1 s,
//! or 60 s → 1 s), an IO tick may stay asleep on the old interval for up
//! to [`TICK_MAX`], holding traffic it has not reported, while the admin
//! tick already applies the new, shorter limit. So the admin tick counts
//! silence from no earlier than one [`TICK_MAX`] after the change: by then
//! every tick that went to sleep before the change has woken, reported its
//! traffic, and switched to the new interval. Nothing on the IO side has to
//! wake early for this, and a host that really went silent is still
//! reclaimed, at most [`TICK_MAX`] later.
//!
//! This module decides and the transports act: it does no IO and never
//! sleeps. TCP runs the tick from one timer task per queue, RDMA from its
//! reap loop's 1 s backstop timer, where an IO queue also checks
//! [`ConnCtx::controller_gone`] on every backstop between ticks.

use std::rc::Rc;
use std::time::{Duration, Instant};

use ioutgt_core::backend::Backend;
use tracing::info;

use crate::dispatch::{AdminState, ConnCtx, Role};

/// Floor on the liveness interval: however short a KATO the host asks
/// for, a queue ticks no more often than this. Also the interval before
/// Connect, so the first tick after it comes promptly, and of an IO queue
/// without a controller.
pub const TICK_MIN: Duration = Duration::from_millis(250);

/// Ceiling on the liveness interval, and the interval at KATO 0 (where a
/// tick still publishes traffic and follows the controller, in case a
/// KATO arrives later or the controller goes away). Also the interval of
/// an admin queue whose Connect failed.
pub const TICK_MAX: Duration = Duration::from_secs(5);

/// What one liveness tick found.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Keep going.
    Alive,
    /// Admin queue: the host has been silent past 2×KATO + one tick. The
    /// controller is marked gone; close the queue.
    KeepAliveExpired {
        /// Time since the host was last heard from.
        silent_ms: u64,
    },
    /// IO queue: the controller is gone; close the queue.
    ControllerGone,
}

/// Liveness interval for a controller with this KATO: half the timeout,
/// clamped to [`TICK_MIN`]..=[`TICK_MAX`]; [`TICK_MAX`] at KATO 0.
///
/// Derived from KATO, not fixed, so a host that asked for a short timeout
/// gets its controller reclaimed promptly, while the common multi-second
/// KATO costs one wakeup every few seconds per queue.
fn interval_for(kato_ms: u32) -> Duration {
    if kato_ms == 0 {
        return TICK_MAX;
    }
    Duration::from_millis(u64::from(kato_ms / 2)).clamp(TICK_MIN, TICK_MAX)
}

/// The keep-alive timeout granted for a requested `kato_ms`: rounded up to
/// whole seconds, as nvmet grants it at Connect and Set Features
/// (`DIV_ROUND_UP(kato, MSEC_PER_SEC)`); 0 (disabled) stays 0.
///
/// Whole seconds also keep the expiry limit (2×KATO + one tick, at least
/// 2.5 s) above the coarsest cadence a transport runs the tick at: RDMA
/// runs it from a 1 s backstop, so with steady IO the admin tick can find
/// no new traffic for about a second, and a 300 ms KATO (limit 850 ms)
/// would expire a busy controller.
pub(crate) fn granted_kato_ms(kato_ms: u32) -> u32 {
    kato_ms.div_ceil(1000).saturating_mul(1000)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

impl<B> AdminState<B> {
    /// The controller's keep-alive timeout in milliseconds: the live value
    /// in its [`Liveness`](ioutgt_core::registry::Liveness), 0 (disabled)
    /// before Connect.
    pub fn kato_ms(&self) -> u32 {
        self.liveness.get().map_or(0, |liveness| liveness.kato_ms())
    }

    /// Set Features KATO: store the new timeout, rounded up to whole
    /// seconds ([`granted_kato_ms`]), where every queue of the controller
    /// reads it, and start the grace that keeps the new limit from applying
    /// before the IO queues have reported under it (see the module docs).
    /// `false` before Connect, when there is no controller.
    pub fn set_kato_ms(&self, kato_ms: u32) -> bool {
        let Some(liveness) = self.liveness.get() else {
            return false;
        };
        liveness.set_kato_ms(granted_kato_ms(kato_ms));
        self.kato_changed.set(Some(Instant::now()));
        true
    }

    /// Keep-alive verdict: `Some(silent_ms)` once the host has been quiet
    /// past 2×KATO + one tick of grace for the poll granularity, `None`
    /// while it is alive or KATO is 0. Consumes the traffic mark, so only
    /// the admin tick may call it.
    fn keepalive_expired(&self) -> Option<u64> {
        let liveness = self.liveness.get()?;
        let kato_ms = liveness.kato_ms();
        if kato_ms == 0 {
            return None;
        }
        let now = Instant::now();
        // Traffic-based keep-alive: commands on an IO queue prove the host
        // is there just as well as a Keep Alive command does.
        if liveness.take_traffic() {
            self.last_heard.set(now);
            return None;
        }
        // Silence counts from the last time the host was heard, but not
        // from before the grace that follows a KATO change has run out.
        let last_heard = self.last_heard.get();
        let counted_from = match self.kato_changed.get() {
            Some(changed) => last_heard.max(changed + TICK_MAX),
            None => last_heard,
        };
        let limit = 2 * Duration::from_millis(u64::from(kato_ms)) + interval_for(kato_ms);
        (now.saturating_duration_since(counted_from) > limit)
            .then(|| millis(now.saturating_duration_since(last_heard)))
    }
}

impl<B: Backend> ConnCtx<B> {
    /// How long the transport waits between two [`liveness_tick`]s:
    /// [`TICK_MIN`] before Connect, then half the live KATO, clamped to
    /// [`TICK_MIN`]..=[`TICK_MAX`] ([`TICK_MAX`] at KATO 0). Re-read it
    /// before every wait: Set Features KATO changes it.
    ///
    /// Without a controller after its Connect ran (the Connect failed), an
    /// admin queue has nothing to check and ticks at [`TICK_MAX`] for as
    /// long as the host keeps it open. An IO queue keeps [`TICK_MIN`]
    /// until it has a controller: were a later Connect on it to succeed
    /// during a long sleep, the traffic it took would go unpublished past
    /// a short KATO, and the admin tick could expire a busy controller.
    ///
    /// [`liveness_tick`]: Self::liveness_tick
    pub fn liveness_interval(&self) -> Duration {
        match &self.role {
            Role::Admin(admin) => match admin.liveness.get() {
                Some(liveness) => interval_for(liveness.kato_ms()),
                None if admin.connect_ran.get() => TICK_MAX,
                None => TICK_MIN,
            },
            Role::Io(io) => io
                .liveness
                .get()
                .map_or(TICK_MIN, |liveness| interval_for(liveness.kato_ms())),
        }
    }

    /// One liveness tick. `activity` is whether this queue took commands
    /// since its last tick. Close the queue on any verdict but
    /// [`Verdict::Alive`].
    ///
    /// - Admin queue: the keep-alive check, which takes the IO queues'
    ///   traffic as being heard from. On expiry it marks the controller
    ///   gone, so its IO queues close too.
    /// - IO queue: publish `activity` to the controller, then report
    ///   [`Verdict::ControllerGone`] once the controller is gone.
    ///
    /// Before Connect there is no controller: [`Verdict::Alive`].
    pub fn liveness_tick(&self, activity: bool) -> Verdict {
        match &self.role {
            Role::Admin(admin) => match admin.keepalive_expired() {
                None => Verdict::Alive,
                Some(silent_ms) => {
                    if let Some(liveness) = admin.liveness.get() {
                        liveness.mark_gone();
                    }
                    Verdict::KeepAliveExpired { silent_ms }
                }
            },
            Role::Io(io) => {
                let Some(liveness) = io.liveness.get() else {
                    return Verdict::Alive;
                };
                if activity {
                    liveness.mark_traffic();
                }
                if liveness.is_gone() {
                    Verdict::ControllerGone
                } else {
                    Verdict::Alive
                }
            }
        }
    }

    /// IO queue: whether its controller is gone, so its next
    /// [`liveness_tick`](Self::liveness_tick) returns
    /// [`Verdict::ControllerGone`]. One relaxed load: cheap enough for a
    /// transport timer that fires more often than
    /// [`liveness_interval`](Self::liveness_interval) (RDMA's backstop), so
    /// the queue follows its controller down without waiting out the
    /// interval. `false` on an admin queue (its own tick decides) and before
    /// Connect.
    pub fn controller_gone(&self) -> bool {
        match &self.role {
            Role::Io(io) => io.liveness.get().is_some_and(|liveness| liveness.is_gone()),
            Role::Admin(_) => false,
        }
    }

    /// Take the controller out of the registry: an admin queue's last
    /// step, after its drain (nvmet's order: the controller outlives the
    /// commands that ran on it). A Connect that reaches the queue after
    /// [`close`](Self::close) is refused, so none can create a controller
    /// this would miss. The removal marks the controller gone. Once per
    /// controller: a later call, or the [`AbandonOnDrop`] guard, does
    /// nothing, so neither can remove a new controller that reused the
    /// cntlid. A no-op on an IO queue and before Connect.
    pub fn retire(&self) {
        let Role::Admin(admin) = &self.role else {
            return;
        };
        if admin.retired.replace(true) {
            return;
        }
        let cntlid = admin.cntlid.get();
        if cntlid != 0 && self.registry.remove(cntlid).is_some() {
            info!(cntlid, "controller removed");
        }
    }

    /// A guard for the transport's connection future: dropped before
    /// [`retire`](Self::retire) ran (a panic, or the future cancelled), it
    /// abandons the controller instead. See [`AbandonOnDrop`].
    #[must_use = "dropping the guard at once abandons the controller"]
    pub fn abandon_on_drop(self: &Rc<Self>) -> AbandonOnDrop<B> {
        AbandonOnDrop(Rc::clone(self))
    }

    /// [`retire`](Self::retire) for the leak path, which may run while the
    /// thread unwinds: mark the controller gone, then remove it from the
    /// registry if that can be done without blocking or panicking. Latched
    /// even before Connect, so a Connect that a leaked slot task runs later
    /// is refused (see `fabrics_exec`).
    fn abandon(&self) {
        let Role::Admin(admin) = &self.role else {
            return;
        };
        if admin.retired.replace(true) {
            return;
        }
        if let Some(liveness) = admin.liveness.get() {
            liveness.mark_gone();
        }
        let cntlid = admin.cntlid.get();
        if cntlid != 0 {
            let _ = self.registry.try_remove(cntlid);
        }
    }
}

/// Abandons a connection's controller if the connection future is dropped
/// before its normal [`ConnCtx::retire`]; a no-op once that has run.
///
/// The future leaks its queue on that path, by design (see
/// `ioutgt-queue`), but must not leave a live controller behind. Dropping
/// this marks the controller gone, so its IO queues close on their next
/// tick, and removes it from the registry with
/// [`Registry::try_remove`](ioutgt_core::registry::Registry::try_remove),
/// which never blocks or panics. If another thread holds the registry
/// lock at that instant, the entry stays (`LIST_CONTROLLER` shows it),
/// gone. Hold it from right after the context is created until after
/// `retire`, so the drain is covered too.
pub struct AbandonOnDrop<B: Backend>(Rc<ConnCtx<B>>);

impl<B: Backend> Drop for AbandonOnDrop<B> {
    fn drop(&mut self) {
        self.0.abandon();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use ioutgt_core::registry::{QueueInfo, Registry};
    use ioutgt_core::subsystem::TransportType;

    use super::*;
    use crate::dispatch::{ConnCtx, Role};
    use crate::testutil::{NoBackend, admin_ctx, connect_sqe, discovery_admin, io_ctx};

    fn qi(qid: u16) -> QueueInfo {
        QueueInfo {
            qid,
            sqsize: 4,
            tid: 1,
            cpus: "*".to_owned(),
            peer: "test".to_owned(),
        }
    }

    fn ago(d: Duration) -> Instant {
        Instant::now()
            .checked_sub(d)
            .expect("monotonic clock past d")
    }

    /// An admin context whose Connect granted `kato_ms` (what
    /// `fabrics_exec` does, without the command).
    fn connected_admin(registry: &Arc<Registry>, kato_ms: u32) -> Rc<ConnCtx<NoBackend>> {
        let ctx = admin_ctx(registry, TransportType::Tcp);
        let cntlid = registry
            .allocate("nqn.test", "nqn.host", 1, kato_ms, qi(0), false)
            .expect("cntlid");
        let admin = ctx.admin().expect("admin");
        admin.cntlid.set(cntlid);
        let _ = admin
            .liveness
            .set(registry.liveness(cntlid).expect("entry"));
        ctx
    }

    /// An IO context attached to controller `cntlid`.
    fn connected_io(registry: &Arc<Registry>, cntlid: u16) -> Rc<ConnCtx<NoBackend>> {
        let ctx = io_ctx(registry);
        let entry = registry
            .install_io_queue(cntlid, "nqn.host", qi(1))
            .expect("io queue");
        let Role::Io(io) = &ctx.role else {
            unreachable!()
        };
        io.cntlid.set(cntlid);
        let _ = io.liveness.set(entry.liveness);
        ctx
    }

    fn cntlid_of(ctx: &ConnCtx<NoBackend>) -> u16 {
        ctx.admin().expect("admin").cntlid.get()
    }

    #[test]
    fn interval_follows_the_live_kato() {
        let registry = Registry::new(1, 0xffef);
        // Before Connect: the floor, so the first tick after Connect comes
        // promptly and picks up the granted KATO.
        assert_eq!(
            admin_ctx(&registry, TransportType::Tcp).liveness_interval(),
            TICK_MIN
        );
        assert_eq!(io_ctx(&registry).liveness_interval(), TICK_MIN);

        let admin = connected_admin(&registry, 0);
        let io = connected_io(&registry, cntlid_of(&admin));
        let liveness = registry.liveness(cntlid_of(&admin)).unwrap();
        for (kato_ms, interval) in [
            (0, TICK_MAX),
            (100, TICK_MIN),
            (1_000, Duration::from_millis(500)),
            (60_000, TICK_MAX),
        ] {
            liveness.set_kato_ms(kato_ms);
            assert_eq!(admin.liveness_interval(), interval, "admin, KATO {kato_ms}");
            assert_eq!(io.liveness_interval(), interval, "io, KATO {kato_ms}");
        }
    }

    /// An admin queue whose Connect failed has no controller to watch, so
    /// it ticks at the ceiling rather than four times a second for as long
    /// as the host keeps the socket open. Before its Connect it keeps the
    /// floor, and a Connect that succeeds switches straight to its KATO's
    /// interval, so the first keep-alive check is not delayed.
    #[test]
    fn admin_queue_without_a_controller_ticks_at_the_ceiling() {
        let registry = Registry::new(1, 0xffef);
        // The zeroed Connect data names no configured subsystem.
        let failed = admin_ctx(&registry, TransportType::Tcp);
        assert_eq!(failed.liveness_interval(), TICK_MIN, "before Connect");
        let outcome = crate::fabrics_exec::execute(&failed, 0, &connect_sqe(1_000));
        assert_ne!(outcome.cqe.status.get() >> 1, crate::status::SUCCESS);
        assert!(registry.is_empty(), "no controller created");
        assert_eq!(
            failed.liveness_interval(),
            TICK_MAX,
            "after a failed Connect"
        );
        assert_eq!(failed.liveness_tick(false), Verdict::Alive);

        let connected = discovery_admin(&registry);
        assert_eq!(connected.liveness_interval(), TICK_MIN, "before Connect");
        let outcome = crate::fabrics_exec::execute(&connected, 0, &connect_sqe(1_000));
        assert_eq!(outcome.cqe.status.get() >> 1, crate::status::SUCCESS);
        assert_eq!(connected.liveness_interval(), interval_for(1_000));
    }

    /// An IO queue keeps the floor until it has a controller, even after a
    /// failed Connect: should a later Connect on the queue succeed, its
    /// next tick must publish the queue's traffic before the admin tick
    /// could count the controller silent.
    #[test]
    fn io_queue_without_a_controller_keeps_the_floor() {
        let registry = Registry::new(1, 0xffef);
        let io = io_ctx(&registry);
        // Connect data with cntlid 0: no such controller.
        let outcome = crate::fabrics_exec::execute(&io, 0, &connect_sqe(0));
        assert_ne!(outcome.cqe.status.get() >> 1, crate::status::SUCCESS);
        assert_eq!(io.liveness_interval(), TICK_MIN);
    }

    #[test]
    fn admin_tick_expires_a_silent_controller_and_marks_it_gone() {
        let registry = Registry::new(1, 0xffef);
        let ctx = connected_admin(&registry, 1_000);
        let liveness = registry.liveness(cntlid_of(&ctx)).unwrap();
        let admin = ctx.admin().unwrap();

        // 2 s of silence is inside 2×KATO + one tick (2.5 s).
        admin.last_heard.set(ago(Duration::from_secs(2)));
        assert_eq!(ctx.liveness_tick(false), Verdict::Alive);
        assert!(!liveness.is_gone());

        admin.last_heard.set(ago(Duration::from_secs(3)));
        match ctx.liveness_tick(false) {
            Verdict::KeepAliveExpired { silent_ms } => assert!(silent_ms >= 3_000, "{silent_ms}"),
            v => panic!("expected expiry, got {v:?}"),
        }
        assert!(liveness.is_gone(), "expiry takes the IO queues down too");
    }

    #[test]
    fn io_traffic_keeps_the_controller_alive() {
        let registry = Registry::new(1, 0xffef);
        let admin = connected_admin(&registry, 1_000);
        let io = connected_io(&registry, cntlid_of(&admin));
        admin
            .admin()
            .unwrap()
            .last_heard
            .set(ago(Duration::from_secs(3)));

        // An idle IO tick publishes nothing...
        assert_eq!(io.liveness_tick(false), Verdict::Alive);
        // ...a busy one does, and the admin tick takes it as being heard.
        assert_eq!(io.liveness_tick(true), Verdict::Alive);
        assert_eq!(admin.liveness_tick(false), Verdict::Alive);
        let heard = admin.admin().unwrap().last_heard.get();
        assert!(
            heard.elapsed() < Duration::from_secs(1),
            "traffic counts as heard"
        );
        // Taken: the next admin tick needs new traffic.
        assert!(!registry.liveness(cntlid_of(&admin)).unwrap().take_traffic());
    }

    #[test]
    fn kato_zero_never_expires() {
        let registry = Registry::new(1, 0xffef);
        let ctx = connected_admin(&registry, 0);
        ctx.admin()
            .unwrap()
            .last_heard
            .set(ago(Duration::from_secs(3_600)));
        assert_eq!(ctx.liveness_tick(false), Verdict::Alive);
        // Before Connect there is no KATO either.
        assert_eq!(
            admin_ctx(&registry, TransportType::Tcp).liveness_tick(false),
            Verdict::Alive
        );
    }

    /// A KATO change is followed by one maximum tick of grace: an IO tick
    /// still asleep on the old interval must get to report its traffic
    /// before the new, shorter limit applies.
    #[test]
    fn kato_change_gives_the_io_queues_one_max_tick_of_grace() {
        let registry = Registry::new(1, 0xffef);
        let ctx = connected_admin(&registry, 60_000);
        let admin = ctx.admin().unwrap();
        assert!(admin.set_kato_ms(1_000));
        assert_eq!(admin.kato_ms(), 1_000);

        // Silent for 4 s, but the KATO changed just now: within the grace.
        admin.last_heard.set(ago(Duration::from_secs(4)));
        assert_eq!(ctx.liveness_tick(false), Verdict::Alive);

        // The change was 6 s ago: the grace (5 s) has passed, but not
        // 2×KATO + one tick (2.5 s) beyond it.
        admin.kato_changed.set(Some(ago(Duration::from_secs(6))));
        assert_eq!(ctx.liveness_tick(false), Verdict::Alive);

        // 8 s ago: past the grace plus the new limit.
        admin.kato_changed.set(Some(ago(Duration::from_secs(8))));
        assert!(matches!(
            ctx.liveness_tick(false),
            Verdict::KeepAliveExpired { silent_ms } if silent_ms >= 4_000
        ));
    }

    /// The granted KATO is the requested one rounded up to whole seconds,
    /// as nvmet does at Connect and Set Features (`DIV_ROUND_UP`).
    #[test]
    fn set_kato_grants_whole_seconds() {
        let registry = Registry::new(1, 0xffef);
        let ctx = connected_admin(&registry, 0);
        let admin = ctx.admin().unwrap();
        for (asked, granted) in [
            (0, 0),
            (1, 1_000),
            (300, 1_000),
            (1_000, 1_000),
            (1_500, 2_000),
            (u32::MAX, u32::MAX),
        ] {
            assert!(admin.set_kato_ms(asked));
            assert_eq!(admin.kato_ms(), granted, "asked for {asked} ms");
        }
    }

    /// A transport may tick only once a second (RDMA runs the tick from its
    /// 1 s backstop), so with steady IO the admin tick can find no traffic
    /// for about a second. A sub-second KATO must not expire a busy
    /// controller on that: it is granted as one second.
    #[test]
    fn sub_second_kato_survives_a_one_second_tick() {
        let registry = Registry::new(1, 0xffef);
        let ctx = connected_admin(&registry, 0);
        let admin = ctx.admin().unwrap();
        assert!(admin.set_kato_ms(300));
        // Past the grace that follows the change.
        admin.kato_changed.set(None);

        admin.last_heard.set(ago(Duration::from_millis(1_200)));
        assert_eq!(ctx.liveness_tick(false), Verdict::Alive);
        // A host that is really gone still expires: 2×1 s + one tick.
        admin.last_heard.set(ago(Duration::from_secs(3)));
        assert!(matches!(
            ctx.liveness_tick(false),
            Verdict::KeepAliveExpired { .. }
        ));
    }

    /// An IO queue can learn that its controller is gone between liveness
    /// ticks, from a timer that fires more often (RDMA's backstop).
    #[test]
    fn controller_gone_is_visible_between_ticks() {
        let registry = Registry::new(1, 0xffef);
        assert!(!io_ctx(&registry).controller_gone(), "before Connect");
        let admin = connected_admin(&registry, 0);
        let io = connected_io(&registry, cntlid_of(&admin));
        assert!(!io.controller_gone());
        assert!(
            !admin.controller_gone(),
            "an admin queue's own tick decides"
        );

        admin.close();
        assert!(io.controller_gone());
        assert!(!admin.controller_gone());
        assert_eq!(io.liveness_tick(false), Verdict::ControllerGone);
    }

    #[test]
    fn set_kato_before_connect_reports_no_controller() {
        let registry = Registry::new(1, 0xffef);
        let ctx = admin_ctx(&registry, TransportType::Tcp);
        assert!(!ctx.admin().unwrap().set_kato_ms(1_000));
    }

    #[test]
    fn io_tick_publishes_activity_and_follows_its_controller() {
        let registry = Registry::new(1, 0xffef);
        let admin = connected_admin(&registry, 0);
        let liveness = registry.liveness(cntlid_of(&admin)).unwrap();
        let io = connected_io(&registry, cntlid_of(&admin));

        assert_eq!(io.liveness_tick(false), Verdict::Alive);
        assert!(!liveness.take_traffic(), "no activity, nothing published");
        assert_eq!(io.liveness_tick(true), Verdict::Alive);
        assert!(liveness.take_traffic(), "activity published, KATO 0 too");

        liveness.mark_gone();
        assert_eq!(io.liveness_tick(true), Verdict::ControllerGone);

        // Before Connect an IO queue has no controller to follow.
        assert_eq!(io_ctx(&registry).liveness_tick(true), Verdict::Alive);
    }

    #[test]
    fn admin_close_marks_the_controller_gone() {
        let registry = Registry::new(1, 0xffef);
        let admin = connected_admin(&registry, 0);
        let liveness = registry.liveness(cntlid_of(&admin)).unwrap();
        let io = connected_io(&registry, cntlid_of(&admin));

        io.close();
        assert!(
            !liveness.is_gone(),
            "an IO queue closing is not the controller"
        );
        assert!(liveness.take_traffic(), "it counts as traffic, as in nvmet");
        admin.close();
        assert!(liveness.is_gone());
        assert_eq!(io.liveness_tick(false), Verdict::ControllerGone);
    }

    #[test]
    fn retire_removes_the_controller_once() {
        // A one-id slice: the next controller reuses the retired cntlid.
        let registry = Registry::new(1, 1);
        let ctx = connected_admin(&registry, 0);
        let guard = ctx.abandon_on_drop();
        let io = connected_io(&registry, 1);
        io.retire();
        assert_eq!(registry.len(), 1, "an IO queue retires nothing");

        ctx.retire();
        assert!(registry.is_empty());
        assert!(io.liveness_tick(false) == Verdict::ControllerGone);

        // A new controller takes cntlid 1. Neither a second retire nor the
        // guard may remove it.
        let other = connected_admin(&registry, 0);
        assert_eq!(cntlid_of(&other), 1);
        ctx.retire();
        drop(guard);
        assert_eq!(registry.len(), 1, "the new controller survives");
        assert!(!registry.liveness(1).unwrap().is_gone());
    }

    #[test]
    fn abandoned_controller_is_marked_gone_and_removed() {
        let registry = Registry::new(1, 0xffef);
        let ctx = connected_admin(&registry, 0);
        let liveness = registry.liveness(cntlid_of(&ctx)).unwrap();
        drop(ctx.abandon_on_drop());
        assert!(liveness.is_gone());
        assert!(registry.is_empty());

        // Before Connect there is nothing to abandon.
        let fresh = admin_ctx(&registry, TransportType::Tcp);
        drop(fresh.abandon_on_drop());
    }
}
