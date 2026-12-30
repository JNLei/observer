//! Synthetic credentials and grants. A caller's tenant can only come from here.

use super::Refusal;
use crate::contract::TenantId;
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Right {
    ReadStatus,
    ReadLogMetadata,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    ServiceAccount,
    /// An agent acting on what someone delegated to it.
    Task,
    Human,
}

#[derive(Clone, Debug)]
pub struct Credential {
    pub kind: Kind,
    pub tenant: TenantId,
    pub subject: &'static str,
    /// Narrows what the subject was granted, and grants nothing.
    pub scope: Vec<Right>,
    /// The first moment at which it is no longer good.
    pub expires: u64,
}

/// Who a credential acts for. Only [`Authority::check`] makes one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Caller {
    tenant: TenantId,
    subject: &'static str,
}

impl Caller {
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    pub fn subject(&self) -> &str {
        self.subject
    }
}

#[derive(Default)]
struct State {
    down: bool,
    now: u64,
    credentials: BTreeMap<&'static str, Credential>,
    /// Empty until someone grants something.
    grants: Vec<(TenantId, &'static str, Right)>,
}

#[derive(Default)]
pub struct Authority(Mutex<State>);

impl Authority {
    /// The subject behind `token`, if it may use `right` in its tenant now:
    /// granted there, in the credential's scope and not expired. Log metadata is
    /// for service accounts alone.
    pub fn check(&self, token: &str, right: Right) -> Result<Caller, Refusal> {
        let state = self.0.lock().map_err(|_| Refusal::Unavailable)?;
        if state.down {
            return Err(Refusal::Unavailable);
        }
        let credential = state.credentials.get(token).ok_or(Refusal::Denied)?;
        let (tenant, subject) = (&credential.tenant, credential.subject);
        let kind_may = right == Right::ReadStatus || credential.kind == Kind::ServiceAccount;
        let granted = state
            .grants
            .iter()
            .any(|(t, s, r)| t == tenant && *s == subject && *r == right);
        if !kind_may
            || !granted
            || !credential.scope.contains(&right)
            || state.now >= credential.expires
        {
            return Err(Refusal::Denied);
        }
        Ok(Caller {
            tenant: tenant.clone(),
            subject,
        })
    }

    fn change(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.0.lock().expect("authority"));
    }

    pub fn add(&self, token: &'static str, credential: Credential) {
        self.change(|s| {
            s.credentials.insert(token, credential);
        });
    }

    pub fn revoke(&self, token: &str) {
        self.change(|s| {
            s.credentials.remove(token);
        });
    }

    pub fn narrow(&self, token: &str, scope: Vec<Right>) {
        self.change(|s| s.credentials.get_mut(token).expect("credential").scope = scope);
    }

    pub fn grant(&self, tenant: &TenantId, subject: &'static str, right: Right) {
        self.change(|s| s.grants.push((tenant.clone(), subject, right)));
    }

    pub fn withdraw(&self, tenant: &TenantId, subject: &str, right: Right) {
        self.change(|s| {
            s.grants
                .retain(|(t, u, r)| !(t == tenant && *u == subject && *r == right));
        });
    }

    pub fn set_time(&self, now: u64) {
        self.change(|s| s.now = now);
    }

    pub fn set_down(&self, down: bool) {
        self.change(|s| s.down = down);
    }
}
