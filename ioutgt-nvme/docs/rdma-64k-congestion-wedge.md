# The "RDMA 64k congestion wedge": postmortem

Status: **resolved** 2026-07-01 (`50420f6`). Rig:
`ioutgt-nvme/testing/two_nic/realwire_rdma.sh` on the mlx5 dev box. The old
congestion-theory writeup is in git history (`f433dc3`).

## 1. Symptom

A controller wedged ~45–90 s after `connect`. Keep-alive (admin queue)
died first, then host IO timed out. Reconnects failed with `-104` /
`ADDR_ERROR`. It seemed to hit only 64k fio phases, and ioutgt and
nvmet together. Weeks went into RoCE congestion theories.

## 2. Root cause: the host's network management

It was not congestion, flow control, or a target bug.

```text
 NetworkManager on the test NIC (no DHCP server on the cable):
  activate ─► DHCP, 45 s timeout ─► failed ─► FLUSH ALL ADDRESSES ─┐
     ▲                                        (target IP + GID)    │
     └────────────────────────── retry ◄───────────────────────────┘
 RC QPs retransmit to a peer they cannot resolve ─► keep-alive lost
```

1. **NetworkManager DHCP loop (the wedge).** An auto-made NM DHCP
   profile on the target NIC retried forever. Every 45 s timeout
   flushed all addresses on the device: the test IP `192.168.50.1` and
   its RoCE GID entries.
2. **Route hijack.** A host policy-routing rule (tailscale) could steer
   the test subnet away from the main table.
3. **PFC leftovers (not the wedge).** An old experiment left PFC on for
   all 8 priorities. mlx5 DCB state is in NIC firmware and survives
   reboots. It was reset to PFC off.

## 3. Evidence

| Symptom | Explanation |
|---|---|
| Wedge ~45–90 s after connect | the next NM flush after `up` added the IP |
| Keep-alive dies first | GID gone; the target cannot send |
| `local_ack_timeout_err`, `roce_adp_retrans`, `req_transport_retries_exceeded` | RC retransmits to an unresolvable peer: the "congestion" fingerprint |
| Both targets wedge, even an idle one | shared flushed IP, not shared load |
| Reconnects fail `-104` / `ADDR_ERROR` | no IP/GID to resolve |
| "Only 64k wedges" | the 64k phases ran at T+30–60 s, where the flush landed |
| Queue size, iodepth, rate limit, PFC, DCQCN, `ack_timeout` did not help | none touch NetworkManager |

## 4. Fixes

**Environment (the real fix):**

- On the box: `/etc/NetworkManager/conf.d/99-rdma-test-unmanaged.conf`
  with `[keyfile] unmanaged-devices=interface-name:<NIC_T>;interface-name:<NIC_I>`.
- `realwire_rdma_up` (`ioutgt-nvme/testing/common/rdma_wire.sh`) also runs
  `nmcli device set <NIC> managed no` and
  `ip rule add to <IP_T>/<PREFIX> lookup main pref 5000`. `down`
  removes the rule.

**ioutgt bugs found on the way** (`ioutgt-nvme::rdma`, all landed):

| Bug | Fix | Commit |
|---|---|---|
| Tag exhaustion killed the queue. The response SEND frees the host's SQ slot before the target reaps the SEND completion and frees the tag, so a correct host can send a command while all tags are held (seen: qids 5/8/9 at the 64k randwrite start) | park the command; drain oldest-first as tags free (nvmet parity). Overrunning the park queue stays fatal | `82a6d00` |
| Writes failed `DATA_XFER_ERROR \| DNR` when the pool was full: `lease_or_owned`'s heap fallback cannot be an RDMA READ target. DNR = no retry, so instant EIO (`mkfs.xfs`, `git clone`, `fio_verify` 8 jobs × qd64) | pool-only `try_lease` + `pool_wait` FIFO (SPDK `pending_buf_queue` shape) | `5cdf71e` |
| No keep-alive enforcement: an aborted connect left 17 QPs in RTS forever | watchdog: tear down an admin queue silent past KATO × 2 + grace; remove the controller at admin teardown; tear down orphan IO queues | `b57069e` |
| Response SENDs lacked `IBV_SEND_SOLICITED`; the host CQ never fired | set the flag | `51bbe5c` |
| CM accept advertised `initiator_depth=1`; concurrent write-data READs were NAKed | advertise the QP's `max_rd_atomic` | `6558c66` |

The last two were real but independent of the wedge. Flow-control
background: [`rdma-flow-control-nvmet-vs-spdk.md`](rdma-flow-control-nvmet-vs-spdk.md).

## 5. Verification (2026-07-01, fresh boot, fixes in place)

- Idle connect: keep-alives healthy past 3 min.
- `fio_perf`, both targets, {4k, 64k} × {randread, randwrite}, qd 128:
  all 8 phases complete. ioutgt ≈ 157K / 167K IOPS at 4k, 6.3 GiB/s 64k
  randread. nvmet ≈ 156K / 171K, 7.0 / 5.8 GiB/s. This proves the wedge
  is gone; it is not a tuned perf A/B.

## 6. Topology: RDMA here is HCA self-loopback

The kernel host (`nvme_rdma_alloc_queue`) and nvmet
(`nvmet_rdma_enable_port`) both call `rdma_create_id(&init_net, …)`.
Under `rdma system netns exclusive` only the target's rdma device is in
`init_net`, so the host binds to **the device the targets listen on**.
Proof: `port_xmit_packets == 0` after gigabytes of IO, and QP pairs
allocated back to back on one device (`lqpn 337 ↔ rqpn 336`). The
netns ping does cross the cable, which made the rig look right. Same-box
A/B is fine for target work; it says nothing about the wire.

## 7. Lessons

1. **Check who else manages the interface before you debug the
   fabric.** An address flush gives the exact counter fingerprint of
   transport loss. `ip monitor` or `journalctl -u NetworkManager`
   during one repro would have found it in minutes.
2. **Correlate with time, not only load.** The wedge tracked time since
   connect, not IO size. A periodic failure points to a timer.
3. **Verify the topology.** One counter disproved "traffic crosses the
   wire". ULPs that pin CM ids to `init_net` defeat netns wire forcing.
4. **Firmware state survives reboots.** A fresh boot is not a clean
   fabric config.
5. **The A/B method worked.** The real target bugs were found because
   the nvmet-vs-ioutgt A/B isolated target behavior.

## Appendix: box state

- Keep the NM unmanaged drop-in: it is the fix.
- NIC DCB: PFC off. Buffer map left at all priorities → buffer 1 (acts
  as the lossy default; `dcb buffer set` back to buffer 0 is blocked).
- Harmless leftovers: polkit `PrivateNetwork=no` drop-in (for
  `rdma system set netns exclusive`), `cpu-performance.service`,
  `nvme_rdma ack_timeout_ms=4000` in modprobe.d.
