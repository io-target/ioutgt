//! The per-tag loop: one persistent task per command slot.

use std::rc::Rc;

use crate::engine::queue::QueueCore;
use crate::engine::slotq::SendList;
use tokio::task::JoinHandle;

/// Spawn one task per slot on the current `LocalSet`, all sharing one
/// `Rc` of `exec`. Every task, and the `Rc<F>`, is allocated here, once;
/// the loop itself allocates nothing.
pub(in crate::queue) fn spawn<C, W, F>(
    core: &Rc<QueueCore<C>>,
    send: &Rc<SendList<W>>,
    exec: F,
) -> Vec<JoinHandle<()>>
where
    C: Copy + 'static,
    W: 'static,
    F: AsyncFn(u16, C) -> W + 'static,
{
    let exec = Rc::new(exec);
    (0..core.sqsize)
        .map(|tag| {
            tokio::task::spawn_local(slot_loop(
                tag,
                Rc::clone(core),
                Rc::clone(send),
                Rc::clone(&exec),
            ))
        })
        .collect()
}

/// `await_command` → `exec` → `begin_respond` → push, forever. The task
/// owns its `Rc`s, so it can outlive a leaked queue handle.
async fn slot_loop<C, W, F>(tag: u16, core: Rc<QueueCore<C>>, send: Rc<SendList<W>>, exec: Rc<F>)
where
    C: Copy + 'static,
    W: 'static,
    F: AsyncFn(u16, C) -> W + 'static,
{
    loop {
        let cmd = core.await_command(tag).await;
        let work = exec(tag, cmd).await;
        // Refused: the queue is poisoned and the transport closes it.
        // Queue nothing; the slot is not ours to respond on.
        if !core.begin_respond(tag) {
            continue;
        }
        send.push(work);
    }
}
