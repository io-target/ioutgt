//! Test scaffolding: a backend that stores nothing, and dispatch contexts
//! built over it without a transport.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use crate::registry::Registry;
use crate::subsystem::{PortConfig, TransportType};
use ioutgt::engine::backend::{Backend, BackendError, LbaRange};
use ioutgt::engine::queue::QueueCore;
use zerocopy::FromZeros;

use crate::dispatch::ConnCtx;
use crate::fabrics::{ConnectCommand, ConnectData, DISCOVERY_NQN, fctype};
use crate::spec::Sqe;
use crate::sqhd::SqHead;
use zerocopy::{FromBytes, IntoBytes};

/// A backend with no storage; the contexts below never reach it.
pub struct NoBackend;

impl Backend for NoBackend {
    fn block_shift(&self) -> u8 {
        9
    }

    fn nr_blocks(&self) -> u64 {
        0
    }

    async fn read(&self, _slba: u64, _buf: &mut [u8]) -> Result<(), BackendError> {
        Err(BackendError::Unsupported)
    }

    async fn write(&self, _slba: u64, _buf: &[u8]) -> Result<(), BackendError> {
        Err(BackendError::Unsupported)
    }

    async fn flush(&self) -> Result<(), BackendError> {
        Ok(())
    }

    async fn write_zeroes(&self, _range: LbaRange) -> Result<(), BackendError> {
        Err(BackendError::Unsupported)
    }
}

/// A port on `trtype` with no subsystems.
pub fn port(trtype: TransportType) -> Arc<PortConfig<NoBackend>> {
    Arc::new(PortConfig {
        traddr: String::new(),
        trsvcid: String::new(),
        trtype,
        max_qid: 1,
        io_queue_size: 4,
        queue_buf_bytes: 16 * ioutgt::engine::pool::PAGE,
        recv_buf_bytes: 0,
        poll: false,
        subsystems: BTreeMap::new(),
    })
}

/// An admin-queue context on `trtype`, not yet connected.
pub fn admin_ctx(registry: &Arc<Registry>, trtype: TransportType) -> Rc<ConnCtx<NoBackend>> {
    ConnCtx::new_admin(
        QueueCore::new(0, 4, 4 * crate::ADMIN_DATA_MAX, Sqe::zeroed()),
        SqHead::new(4, false),
        port(trtype),
        Arc::clone(registry),
        Box::new(ConnectData::new_zeroed()),
        "test".to_owned(),
    )
}

/// An admin queue whose Connect data asks the discovery controller for
/// a new (dynamic) controller.
pub fn discovery_admin(registry: &Arc<Registry>) -> Rc<ConnCtx<NoBackend>> {
    let mut data = ConnectData::new_zeroed();
    data.cntlid.set(0xFFFF);
    data.subsysnqn[..DISCOVERY_NQN.len()].copy_from_slice(DISCOVERY_NQN.as_bytes());
    let host = b"nqn.2014-08.org.nvmexpress:uuid:test-host";
    data.hostnqn[..host.len()].copy_from_slice(host);
    ConnCtx::new_admin(
        QueueCore::new(0, 4, 4 * crate::ADMIN_DATA_MAX, Sqe::zeroed()),
        SqHead::new(4, false),
        port(TransportType::Tcp),
        Arc::clone(registry),
        Box::new(data),
        "test".to_owned(),
    )
}

/// A Connect command asking for `kato_ms`; the queue's context supplies
/// the Connect data.
pub fn connect_sqe(kato_ms: u32) -> Sqe {
    let mut cmd = ConnectCommand::new_zeroed();
    cmd.opcode = crate::spec::admin_opcode::FABRICS;
    cmd.fctype = fctype::CONNECT;
    cmd.cid.set(7);
    cmd.sqsize.set(3);
    cmd.kato.set(kato_ms);
    Sqe::read_from_bytes(cmd.as_bytes()).expect("64-byte command")
}

/// An IO-queue (qid 1) context, not yet connected.
pub fn io_ctx(registry: &Arc<Registry>) -> Rc<ConnCtx<NoBackend>> {
    ConnCtx::new_io(
        QueueCore::new(1, 4, 16 * ioutgt::engine::pool::PAGE, Sqe::zeroed()),
        SqHead::new(4, false),
        port(TransportType::Tcp),
        Arc::clone(registry),
        Box::new(ConnectData::new_zeroed()),
        "test".to_owned(),
    )
}
