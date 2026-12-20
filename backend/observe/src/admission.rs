//! Independent global and per-tenant admission with byte budgets.
//!
//! A [`Reservation`] charges one request slot and a number of in-flight bytes;
//! both are released on drop, so there is no indefinite charge (unlike the
//! v0.3 `retain()` path). Tenant-level exhaustion is a retryable 429; global
//! exhaustion is a retryable 503.

use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub struct Lane {
    global_requests: usize,
    global_bytes: usize,
    tenant_requests: usize,
    tenant_bytes: usize,
    /// tenant id -> (active requests, active bytes)
    active: Mutex<HashMap<u64, (usize, usize)>>,
}

pub struct Reservation {
    lane: Arc<Lane>,
    tenant: u64,
    bytes: usize,
}

impl Lane {
    pub fn new(
        global_requests: usize,
        global_bytes: usize,
        tenant_requests: usize,
        tenant_bytes: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            global_requests,
            global_bytes,
            tenant_requests,
            tenant_bytes,
            active: Mutex::new(HashMap::new()),
        })
    }

    /// Reserve one request slot and `bytes` of in-flight budget for a tenant.
    /// Tenant limits are checked before global limits so the status is
    /// attributable (429 vs 503).
    pub fn enter(self: &Arc<Self>, tenant: u64, bytes: usize) -> Result<Reservation> {
        let mut active = self.active.lock().map_err(|_| Error::Internal)?;
        let (t_req, t_bytes) = active.get(&tenant).copied().unwrap_or((0, 0));
        if t_req >= self.tenant_requests || t_bytes + bytes > self.tenant_bytes {
            return Err(Error::QuotaExceeded);
        }
        let (g_req, g_bytes) = active
            .values()
            .fold((0usize, 0usize), |(a, b), (r, by)| (a + r, b + by));
        if g_req >= self.global_requests || g_bytes + bytes > self.global_bytes {
            return Err(Error::Unavailable);
        }
        let e = active.entry(tenant).or_insert((0, 0));
        e.0 += 1;
        e.1 += bytes;
        Ok(Reservation {
            lane: self.clone(),
            tenant,
            bytes,
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut active = self.lane.active.lock().unwrap();
        let e = active.get_mut(&self.tenant).expect("active reservation");
        e.0 -= 1;
        e.1 -= self.bytes;
        if e.0 == 0 {
            active.remove(&self.tenant);
        }
    }
}
