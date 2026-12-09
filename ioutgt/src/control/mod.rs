//! Control plane, protocol-neutral.
//!
//! [`server`]: the newline-delimited JSON API over a Unix domain
//! socket, running on the control thread (never the IO path). It owns
//! the transport and `GET_STATS` aggregation; every other op goes to
//! the protocol's [`server::CtlOps`]. [`config`]: the backend selection
//! payload, built by [`server::build_backend`].

pub mod config;
pub mod server;
