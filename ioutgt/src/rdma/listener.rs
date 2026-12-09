//! The RDMA-CM listener: bind a CM event channel, accept connect requests,
//! and pump (ack) the lifecycle events of already-accepted connections in
//! between. Generic over the protocol's admission rule ([`CmAdmit`]), which
//! parses the connect private data or names the reject private data. Meant
//! for its own CM reactor thread, with zero coupling to the queues' reactors.

use std::io;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::sync::Notify;

use crate::rdma::cm::{CmChannel, EventType, Identifier};
use crate::rdma::oerr;

/// Decides, on the CM thread, whether a connect request is admitted.
pub trait CmAdmit: Send + 'static {
    /// What an admitted request carries to the handshake.
    type Req: Send + 'static;
    /// `Ok` admits; `Err` is the private data sent with the reject.
    fn admit(private_data: &[u8]) -> Result<Self::Req, Vec<u8>>;
}

/// A freshly accepted connection request, pre-QP-build: the cm_id plus the
/// request [`CmAdmit::admit`] parsed from the host's private data. The
/// CM-thread half of accepting; [`RdmaListener::accept`] produces it and the
/// caller turns it into its per-connection state.
pub struct RdmaRaw<R> {
    /// The accepted CM identifier.
    pub id: Identifier,
    /// The admitted request (the protocol's parsed connect private data).
    pub req: R,
    /// Fired by the listener when this connection's `Disconnected` arrives; the
    /// queue's reap loop ends on it.
    pub stop: Arc<Notify>,
}

/// A live accepted connection the listener tracks: its cm_id (kept alive +
/// matched against later CM events) and the stop signal to end its queue.
struct ConnSlot {
    id: Identifier,
    stop: Arc<Notify>,
}

/// The RDMA-CM listener: a bound CM event channel that yields one accepted
/// connection per [`accept`](Self::accept), pumping (acking) the lifecycle events
/// of already-accepted connections in between. This is the connection-source seam
/// (the harness `Transport::bind`/`accept`); it owns the CM channel and holds
/// accepted cm_ids alive (best-effort teardown: an entry is pruned only on a
/// graceful `Disconnected`; an abrupt host loss leaves it until the listener
/// drops).
/// `A` admits or rejects each connect request.
pub struct RdmaListener<A: CmAdmit> {
    ch: CmChannel,
    /// The listening cm_id — kept alive for the channel's lifetime.
    _listen_id: Identifier,
    /// Live accepted connections; entries are pruned on `Disconnected` (which
    /// also fires the connection's stop signal), bounding this across reconnects.
    conns: Vec<ConnSlot>,
    _admit: PhantomData<fn() -> A>,
}

impl<A: CmAdmit> RdmaListener<A> {
    /// Bind a CM event channel + listen cm_id to `listen` and start listening.
    pub async fn bind(listen: SocketAddr) -> io::Result<RdmaListener<A>> {
        let ch = CmChannel::new()?;
        let listen_id = ch.create_id()?;
        // The RDMA device's GID/IP association is populated asynchronously after a
        // soft-RoCE (rxe) netdev is added, so `rdma_bind_addr` on the concrete IP
        // can transiently fail with ENODEV even once the port is ACTIVE. Retry.
        // (Binding the unspecified address would skip GID resolution but does not
        // receive connects on rxe, so we bind the concrete IP.)
        let mut attempt = 0;
        loop {
            match listen_id.bind_addr(listen) {
                Ok(()) => break,
                Err(e) if attempt < 120 => {
                    attempt += 1;
                    if attempt % 8 == 0 {
                        tracing::info!(
                            "rdma-cm bind {listen} not ready (attempt {attempt}): {e:?}"
                        );
                    }
                    crate::uring::ops::sleep(std::time::Duration::from_millis(250))?.await?;
                }
                Err(e) => return Err(e),
            }
        }
        listen_id.listen(128)?;
        Ok(RdmaListener {
            ch,
            _listen_id: listen_id,
            conns: Vec::new(),
            _admit: PhantomData,
        })
    }

    /// Await the next accepted connection. The CM channel multiplexes all cm_ids,
    /// so this also acks the lifecycle events of already-accepted connections
    /// (Established, Disconnected, …) and rejects the connect requests `A`
    /// does not admit, returning only on an admitted CONNECT_REQUEST.
    pub async fn accept(&mut self) -> io::Result<RdmaRaw<A::Req>> {
        loop {
            let event = self.ch.next_event().await?;
            match event.event_type() {
                EventType::ConnectRequest => {
                    // Reject with the protocol's reject private data so the
                    // host logs the reason instead of a bare reject. Adopt
                    // even when rejecting: ownership of the child cm_id is
                    // ours either way; dropping it destroys it.
                    let admitted = A::admit(&event.private_data());
                    match (admitted, self.ch.adopt(&event)) {
                        (Ok(req), Ok(id)) => {
                            let stop = Arc::new(Notify::new());
                            self.conns.push(ConnSlot {
                                id: id.clone(),
                                stop: Arc::clone(&stop),
                            });
                            event.ack().map_err(oerr)?;
                            return Ok(RdmaRaw { id, req, stop });
                        }
                        (Err(reject), id) => {
                            if let Ok(id) = id {
                                let _ = id.reject(&reject);
                            }
                            event.ack().map_err(oerr)?;
                        }
                        (Ok(_), Err(e)) => {
                            tracing::warn!("rdma-cm connect request without cm_id: {e}");
                            event.ack().map_err(oerr)?;
                        }
                    }
                }
                EventType::Established => event.ack().map_err(oerr)?,
                // The host tore the connection down: drop our keep-alive cm_id
                // clone so it isn't retained for the process lifetime (bounds
                // `conns` across reconnect churn — a reconnect-soak leak fix). The
                // queue's own clone (in the transport's connection) drops when its
                // reap loop ends on the flushed completions, so the cm_id is
                // destroyed then.
                EventType::Disconnected => {
                    // Match by raw pointer (never dereferenced): only a cm_id we
                    // still hold alive can compare equal. Send the DREP, fire the
                    // connection's stop signal so its reap loop ends (our
                    // manually-built QP isn't cm_id-associated, so
                    // rdma_disconnect doesn't flush it), and drop the slot —
                    // bounding `conns` across reconnects.
                    let raw = event.raw_id();
                    if let Some(pos) = self.conns.iter().position(|c| c.id.is_raw(raw)) {
                        let slot = self.conns.swap_remove(pos);
                        let _ = slot.id.disconnect();
                        slot.stop.notify_one();
                    }
                    event.ack().map_err(oerr)?;
                }
                other => {
                    tracing::debug!("rdma-cm event {other:?}");
                    event.ack().map_err(oerr)?;
                }
            }
        }
    }
}
