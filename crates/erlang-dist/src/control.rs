#![forbid(unsafe_code)]

//! Typed Erlang/OTP Distribution v6 control messages (`SEND_SENDER`, `REG_SEND`,
//! `ALIAS_SEND`, `MONITOR_P`/`DEMONITOR_P`/`MONITOR_P_EXIT`, `LINK`/`UNLINK_ID`/
//! `UNLINK_ID_ACK`, `EXIT`/`EXIT2`, and `PAYLOAD_*` variants).

use crate::error::EtfError;
use crate::handshake::{DFLAG_EXIT_PAYLOAD, DFLAG_SEND_SENDER, DFLAG_UNLINK_ID};
use crate::term::{ErlPid, ErlRef, Term};

/// Distribution control message opcodes (OTP ERTS `dist.h`).
pub const DOP_LINK: i64 = 1;
pub const DOP_SEND: i64 = 2;
pub const DOP_EXIT: i64 = 3;
pub const DOP_UNLINK: i64 = 4;
pub const DOP_NODE_LINK: i64 = 5;
pub const DOP_REG_SEND: i64 = 6;
pub const DOP_GROUP_LEADER: i64 = 7;
pub const DOP_EXIT2: i64 = 8;
pub const DOP_SEND_TT: i64 = 12;
pub const DOP_EXIT_TT: i64 = 13;
pub const DOP_REG_SEND_TT: i64 = 16;
pub const DOP_EXIT2_TT: i64 = 18;
pub const DOP_MONITOR_P: i64 = 19;
pub const DOP_DEMONITOR_P: i64 = 20;
pub const DOP_MONITOR_P_EXIT: i64 = 21;
pub const DOP_SEND_SENDER: i64 = 22;
pub const DOP_SEND_SENDER_TT: i64 = 23;
pub const DOP_PAYLOAD_EXIT: i64 = 24;
pub const DOP_PAYLOAD_EXIT_TT: i64 = 25;
pub const DOP_PAYLOAD_EXIT2: i64 = 26;
pub const DOP_PAYLOAD_EXIT2_TT: i64 = 27;
pub const DOP_PAYLOAD_MONITOR_P_EXIT: i64 = 28;
pub const DOP_ALIAS_SEND: i64 = 33;
pub const DOP_ALIAS_SEND_TT: i64 = 34;
pub const DOP_UNLINK_ID: i64 = 35;
pub const DOP_UNLINK_ID_ACK: i64 = 36;

/// Target process identifier in `MONITOR_P`, `DEMONITOR_P`, and `MONITOR_P_EXIT`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ProcTarget {
    /// Physical Erlang PID.
    Pid(ErlPid),
    /// Locally registered process name atom.
    Name(String),
}

impl ProcTarget {
    /// Encodes as `Term::Pid` or `Term::Atom`.
    pub fn to_term(&self) -> Term {
        match self {
            Self::Pid(p) => Term::Pid(p.clone()),
            Self::Name(n) => Term::atom(n.clone()),
        }
    }

    /// Parses from `Term::Pid` or `Term::Atom`.
    ///
    /// # Errors
    ///
    /// Returns [`EtfError::Encode`] if `term` is neither a `Pid` nor an `Atom`.
    pub fn from_term(term: &Term) -> Result<Self, EtfError> {
        match term {
            Term::Pid(p) => Ok(Self::Pid(p.clone())),
            Term::Atom(s) => Ok(Self::Name(s.clone())),
            other => Err(EtfError::Encode(format!(
                "expected Pid or Atom for ProcTarget, got {other:?}"
            ))),
        }
    }
}

/// Decoded OTP Distribution control + payload message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DistMessage {
    /// `LINK` (1): `{1, FromPid, ToPid}`
    Link { from: ErlPid, to: ErlPid },
    /// `SEND` (2/12) or `SEND_SENDER` (22/23): message sent directly to a `Pid`.
    Send {
        from: Option<ErlPid>,
        to: ErlPid,
        payload: Term,
    },
    /// `REG_SEND` (6/16): message sent to a registered process name atom.
    RegSend {
        from: ErlPid,
        to_name: String,
        payload: Term,
    },
    /// `ALIAS_SEND` (33/34): OTP 24+ message sent directly to a process alias `Ref`.
    AliasSend {
        from: ErlPid,
        alias: ErlRef,
        payload: Term,
    },
    /// `EXIT` (3/13/24/25): linked process exit notification.
    Exit {
        from: ErlPid,
        to: ErlPid,
        reason: Term,
    },
    /// `EXIT2` (8/18/26/27): explicit `erlang:exit/2` kill signal.
    Exit2 {
        from: ErlPid,
        to: ErlPid,
        reason: Term,
    },
    /// Legacy `UNLINK` (4): `{4, FromPid, ToPid}`
    Unlink { from: ErlPid, to: ErlPid },
    /// OTP 23+ `UNLINK_ID` (35): `{35, Id, FromPid, ToPid}`
    UnlinkId { id: u64, from: ErlPid, to: ErlPid },
    /// OTP 23+ `UNLINK_ID_ACK` (36): `{36, Id, FromPid, ToPid}`
    UnlinkIdAck { id: u64, from: ErlPid, to: ErlPid },
    /// `MONITOR_P` (19): `{19, FromPid, ToProc, Ref}`
    MonitorP {
        from: ErlPid,
        to_proc: ProcTarget,
        monitor_ref: ErlRef,
    },
    /// `DEMONITOR_P` (20): `{20, FromPid, ToProc, Ref}`
    DemonitorP {
        from: ErlPid,
        to_proc: ProcTarget,
        monitor_ref: ErlRef,
    },
    /// `MONITOR_P_EXIT` (21) or `PAYLOAD_MONITOR_P_EXIT` (28): monitor DOWN notification.
    MonitorPExit {
        from_proc: ProcTarget,
        to_pid: ErlPid,
        monitor_ref: ErlRef,
        reason: Term,
    },
    /// `NODE_LINK` (5) / `GROUP_LEADER` (7) / other unhandled control messages.
    Other { control: Term, payload: Option<Term> },
}

fn expect_pid(term: &Term, field: &str) -> Result<ErlPid, EtfError> {
    match term {
        Term::Pid(p) => Ok(p.clone()),
        other => Err(EtfError::Encode(format!(
            "expected Pid for {field}, got {other:?}"
        ))),
    }
}

fn expect_ref(term: &Term, field: &str) -> Result<ErlRef, EtfError> {
    match term {
        Term::Reference(r) => Ok(r.clone()),
        other => Err(EtfError::Encode(format!(
            "expected Reference for {field}, got {other:?}"
        ))),
    }
}

fn expect_atom(term: &Term, field: &str) -> Result<String, EtfError> {
    match term {
        Term::Atom(s) => Ok(s.clone()),
        other => Err(EtfError::Encode(format!(
            "expected Atom for {field}, got {other:?}"
        ))),
    }
}

impl DistMessage {
    /// Decodes a pair of `(control_term, optional_payload_term)` into a typed [`DistMessage`].
    ///
    /// # Errors
    ///
    /// Returns [`EtfError`] if a known control opcode has missing payload or malformed field types.
    #[allow(clippy::too_many_lines)]
    pub fn decode(control: Term, payload: Option<Term>) -> Result<Self, EtfError> {
        let Some(elems) = control.as_tuple() else {
            return Ok(Self::Other { control, payload });
        };
        let Some(op) = elems.first().and_then(Term::as_i64) else {
            return Ok(Self::Other { control, payload });
        };

        match op {
            DOP_LINK if elems.len() == 3 => Ok(Self::Link {
                from: expect_pid(&elems[1], "LINK.from")?,
                to: expect_pid(&elems[2], "LINK.to")?,
            }),
            DOP_SEND | DOP_SEND_TT if elems.len() >= 3 => {
                let msg = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("SEND missing payload term"))
                })?;
                Ok(Self::Send {
                    from: None,
                    to: expect_pid(&elems[2], "SEND.to")?,
                    payload: msg,
                })
            }
            DOP_SEND_SENDER | DOP_SEND_SENDER_TT if elems.len() >= 3 => {
                let msg = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("SEND_SENDER missing payload term"))
                })?;
                Ok(Self::Send {
                    from: Some(expect_pid(&elems[1], "SEND_SENDER.from")?),
                    to: expect_pid(&elems[2], "SEND_SENDER.to")?,
                    payload: msg,
                })
            }
            DOP_REG_SEND | DOP_REG_SEND_TT if elems.len() >= 4 => {
                let msg = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("REG_SEND missing payload term"))
                })?;
                Ok(Self::RegSend {
                    from: expect_pid(&elems[1], "REG_SEND.from")?,
                    to_name: expect_atom(&elems[3], "REG_SEND.to_name")?,
                    payload: msg,
                })
            }
            DOP_ALIAS_SEND | DOP_ALIAS_SEND_TT if elems.len() >= 3 => {
                let msg = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("ALIAS_SEND missing payload term"))
                })?;
                Ok(Self::AliasSend {
                    from: expect_pid(&elems[1], "ALIAS_SEND.from")?,
                    alias: expect_ref(&elems[2], "ALIAS_SEND.alias")?,
                    payload: msg,
                })
            }
            DOP_EXIT if elems.len() == 4 => Ok(Self::Exit {
                from: expect_pid(&elems[1], "EXIT.from")?,
                to: expect_pid(&elems[2], "EXIT.to")?,
                reason: elems[3].clone(),
            }),
            DOP_EXIT_TT if elems.len() == 5 => Ok(Self::Exit {
                from: expect_pid(&elems[1], "EXIT_TT.from")?,
                to: expect_pid(&elems[2], "EXIT_TT.to")?,
                reason: elems[4].clone(),
            }),
            DOP_PAYLOAD_EXIT | DOP_PAYLOAD_EXIT_TT if elems.len() >= 3 => {
                let reason = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("PAYLOAD_EXIT missing reason payload"))
                })?;
                Ok(Self::Exit {
                    from: expect_pid(&elems[1], "PAYLOAD_EXIT.from")?,
                    to: expect_pid(&elems[2], "PAYLOAD_EXIT.to")?,
                    reason,
                })
            }
            DOP_EXIT2 if elems.len() == 4 => Ok(Self::Exit2 {
                from: expect_pid(&elems[1], "EXIT2.from")?,
                to: expect_pid(&elems[2], "EXIT2.to")?,
                reason: elems[3].clone(),
            }),
            DOP_EXIT2_TT if elems.len() == 5 => Ok(Self::Exit2 {
                from: expect_pid(&elems[1], "EXIT2_TT.from")?,
                to: expect_pid(&elems[2], "EXIT2_TT.to")?,
                reason: elems[4].clone(),
            }),
            DOP_PAYLOAD_EXIT2 | DOP_PAYLOAD_EXIT2_TT if elems.len() >= 3 => {
                let reason = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("PAYLOAD_EXIT2 missing reason payload"))
                })?;
                Ok(Self::Exit2 {
                    from: expect_pid(&elems[1], "PAYLOAD_EXIT2.from")?,
                    to: expect_pid(&elems[2], "PAYLOAD_EXIT2.to")?,
                    reason,
                })
            }
            DOP_UNLINK if elems.len() == 3 => Ok(Self::Unlink {
                from: expect_pid(&elems[1], "UNLINK.from")?,
                to: expect_pid(&elems[2], "UNLINK.to")?,
            }),
            DOP_UNLINK_ID if elems.len() == 4 => {
                let id = elems[1]
                    .as_u64()
                    .ok_or_else(|| EtfError::Encode(String::from("UNLINK_ID.id not u64")))?;
                Ok(Self::UnlinkId {
                    id,
                    from: expect_pid(&elems[2], "UNLINK_ID.from")?,
                    to: expect_pid(&elems[3], "UNLINK_ID.to")?,
                })
            }
            DOP_UNLINK_ID_ACK if elems.len() == 4 => {
                let id = elems[1]
                    .as_u64()
                    .ok_or_else(|| EtfError::Encode(String::from("UNLINK_ID_ACK.id not u64")))?;
                Ok(Self::UnlinkIdAck {
                    id,
                    from: expect_pid(&elems[2], "UNLINK_ID_ACK.from")?,
                    to: expect_pid(&elems[3], "UNLINK_ID_ACK.to")?,
                })
            }
            DOP_MONITOR_P if elems.len() == 4 => Ok(Self::MonitorP {
                from: expect_pid(&elems[1], "MONITOR_P.from")?,
                to_proc: ProcTarget::from_term(&elems[2])?,
                monitor_ref: expect_ref(&elems[3], "MONITOR_P.ref")?,
            }),
            DOP_DEMONITOR_P if elems.len() == 4 => Ok(Self::DemonitorP {
                from: expect_pid(&elems[1], "DEMONITOR_P.from")?,
                to_proc: ProcTarget::from_term(&elems[2])?,
                monitor_ref: expect_ref(&elems[3], "DEMONITOR_P.ref")?,
            }),
            DOP_MONITOR_P_EXIT if elems.len() == 5 => Ok(Self::MonitorPExit {
                from_proc: ProcTarget::from_term(&elems[1])?,
                to_pid: expect_pid(&elems[2], "MONITOR_P_EXIT.to_pid")?,
                monitor_ref: expect_ref(&elems[3], "MONITOR_P_EXIT.ref")?,
                reason: elems[4].clone(),
            }),
            DOP_PAYLOAD_MONITOR_P_EXIT if elems.len() == 4 => {
                let reason = payload.ok_or_else(|| {
                    EtfError::Encode(String::from("PAYLOAD_MONITOR_P_EXIT missing reason payload"))
                })?;
                Ok(Self::MonitorPExit {
                    from_proc: ProcTarget::from_term(&elems[1])?,
                    to_pid: expect_pid(&elems[2], "PAYLOAD_MONITOR_P_EXIT.to_pid")?,
                    monitor_ref: expect_ref(&elems[3], "PAYLOAD_MONITOR_P_EXIT.ref")?,
                    reason,
                })
            }
            _ => Ok(Self::Other { control, payload }),
        }
    }

    /// Encodes a [`DistMessage`] into `(control_term, optional_payload_term)` honoring
    /// the peer's negotiated distribution capability flags.
    #[allow(clippy::too_many_lines)]
    pub fn encode(&self, negotiated_flags: u64) -> (Term, Option<Term>) {
        let use_exit_payload = (negotiated_flags & DFLAG_EXIT_PAYLOAD) != 0;
        let use_send_sender = (negotiated_flags & DFLAG_SEND_SENDER) != 0;
        let use_unlink_id = (negotiated_flags & DFLAG_UNLINK_ID) != 0;

        match self {
            Self::Link { from, to } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_LINK),
                    Term::Pid(from.clone()),
                    Term::Pid(to.clone()),
                ]),
                None,
            ),
            Self::Send { from, to, payload } => {
                if let Some(sender) = from
                    && use_send_sender
                {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_SEND_SENDER),
                            Term::Pid(sender.clone()),
                            Term::Pid(to.clone()),
                        ]),
                        Some(payload.clone()),
                    )
                } else {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_SEND),
                            Term::atom(""),
                            Term::Pid(to.clone()),
                        ]),
                        Some(payload.clone()),
                    )
                }
            }
            Self::RegSend {
                from,
                to_name,
                payload,
            } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_REG_SEND),
                    Term::Pid(from.clone()),
                    Term::atom(""),
                    Term::atom(to_name.clone()),
                ]),
                Some(payload.clone()),
            ),
            Self::AliasSend {
                from,
                alias,
                payload,
            } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_ALIAS_SEND),
                    Term::Pid(from.clone()),
                    Term::Reference(alias.clone()),
                ]),
                Some(payload.clone()),
            ),
            Self::Exit { from, to, reason } => {
                if use_exit_payload {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_PAYLOAD_EXIT),
                            Term::Pid(from.clone()),
                            Term::Pid(to.clone()),
                        ]),
                        Some(reason.clone()),
                    )
                } else {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_EXIT),
                            Term::Pid(from.clone()),
                            Term::Pid(to.clone()),
                            reason.clone(),
                        ]),
                        None,
                    )
                }
            }
            Self::Exit2 { from, to, reason } => {
                if use_exit_payload {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_PAYLOAD_EXIT2),
                            Term::Pid(from.clone()),
                            Term::Pid(to.clone()),
                        ]),
                        Some(reason.clone()),
                    )
                } else {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_EXIT2),
                            Term::Pid(from.clone()),
                            Term::Pid(to.clone()),
                            reason.clone(),
                        ]),
                        None,
                    )
                }
            }
            Self::Unlink { from, to } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_UNLINK),
                    Term::Pid(from.clone()),
                    Term::Pid(to.clone()),
                ]),
                None,
            ),
            Self::UnlinkId { id, from, to } => {
                if use_unlink_id {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_UNLINK_ID),
                            Term::from_u64(*id),
                            Term::Pid(from.clone()),
                            Term::Pid(to.clone()),
                        ]),
                        None,
                    )
                } else {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_UNLINK),
                            Term::Pid(from.clone()),
                            Term::Pid(to.clone()),
                        ]),
                        None,
                    )
                }
            }
            Self::UnlinkIdAck { id, from, to } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_UNLINK_ID_ACK),
                    Term::from_u64(*id),
                    Term::Pid(from.clone()),
                    Term::Pid(to.clone()),
                ]),
                None,
            ),
            Self::MonitorP {
                from,
                to_proc,
                monitor_ref,
            } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_MONITOR_P),
                    Term::Pid(from.clone()),
                    to_proc.to_term(),
                    Term::Reference(monitor_ref.clone()),
                ]),
                None,
            ),
            Self::DemonitorP {
                from,
                to_proc,
                monitor_ref,
            } => (
                Term::Tuple(vec![
                    Term::FixInt(DOP_DEMONITOR_P),
                    Term::Pid(from.clone()),
                    to_proc.to_term(),
                    Term::Reference(monitor_ref.clone()),
                ]),
                None,
            ),
            Self::MonitorPExit {
                from_proc,
                to_pid,
                monitor_ref,
                reason,
            } => {
                if use_exit_payload {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_PAYLOAD_MONITOR_P_EXIT),
                            from_proc.to_term(),
                            Term::Pid(to_pid.clone()),
                            Term::Reference(monitor_ref.clone()),
                        ]),
                        Some(reason.clone()),
                    )
                } else {
                    (
                        Term::Tuple(vec![
                            Term::FixInt(DOP_MONITOR_P_EXIT),
                            from_proc.to_term(),
                            Term::Pid(to_pid.clone()),
                            Term::Reference(monitor_ref.clone()),
                            reason.clone(),
                        ]),
                        None,
                    )
                }
            }
            Self::Other { control, payload } => (control.clone(), payload.clone()),
        }
    }
}
