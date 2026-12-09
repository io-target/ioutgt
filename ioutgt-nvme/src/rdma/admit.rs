//! NVMe/RDMA admission of RDMA-CM connect requests: the [`CmAdmit`] rule the
//! CM listener ([`ioutgt::rdma::listener`]) applies to each CONNECT_REQUEST's
//! private data (`nvme_rdma_cm_req`, [`crate::rdma::cmproto`]).

use ioutgt::rdma::listener::CmAdmit;

use crate::rdma::cmproto::{CM_FMT_1_0, CmRej, CmReq, reject_status};

/// Admits a connect request whose private data is a well-formed
/// `nvme_rdma_cm_req` of record format 1.0. Anything else is rejected with
/// the matching `nvme_rdma_cm_rej` status so the host logs the reason
/// instead of a bare reject (nvmet parity): a short or unparsable record
/// with `INVALID_LEN`, another record format with `INVALID_RECFMT`. The
/// queue id and sizes are the handshake's to check.
pub struct NvmeAdmit;

impl CmAdmit for NvmeAdmit {
    type Req = CmReq;

    fn admit(private_data: &[u8]) -> Result<CmReq, Vec<u8>> {
        let sts = match CmReq::parse(private_data) {
            Ok(req) if req.recfmt != CM_FMT_1_0 => reject_status::INVALID_RECFMT,
            Ok(req) => return Ok(req),
            Err(_) => reject_status::INVALID_LEN,
        };
        tracing::warn!(sts, "nvme-rdma rejecting connect request");
        Err(CmRej::new(sts).to_bytes().to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admit_matches_nvme_rdma_cm_rules() {
        let good = CmReq {
            recfmt: CM_FMT_1_0,
            qid: 1,
            hrqsize: 32,
            hsqsize: 31,
            cntlid: 0xffff,
        }
        .to_bytes();
        assert_eq!(NvmeAdmit::admit(&good).unwrap().qid, 1);

        let mut bad_fmt = good;
        bad_fmt[0..2].copy_from_slice(&1u16.to_le_bytes());
        assert_eq!(
            NvmeAdmit::admit(&bad_fmt).unwrap_err(),
            CmRej::new(reject_status::INVALID_RECFMT).to_bytes()
        );

        assert_eq!(
            NvmeAdmit::admit(&good[..4]).unwrap_err(),
            CmRej::new(reject_status::INVALID_LEN).to_bytes()
        );
    }
}
