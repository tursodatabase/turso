//! Ports of `src/backend/utils/adt/multirangetypes.c`.

use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];
