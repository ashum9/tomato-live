use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "UPPERCASE")]
pub enum OrderStatus {
    Placed,
    Accepted,
    Ready,
    #[serde(rename = "PICKED_UP")]
    PickedUp,
    Delivered,
    Cancelled,
}

impl OrderStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            OrderStatus::Placed => "PLACED",
            OrderStatus::Accepted => "ACCEPTED",
            OrderStatus::Ready => "READY",
            OrderStatus::PickedUp => "PICKED_UP",
            OrderStatus::Delivered => "DELIVERED",
            OrderStatus::Cancelled => "CANCELLED",
        }
    }

    pub fn parse_normalized(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PLACED" => Some(OrderStatus::Placed),
            "ACCEPTED" => Some(OrderStatus::Accepted),
            "READY" => Some(OrderStatus::Ready),
            "PICKED_UP" | "PICKEDUP" => Some(OrderStatus::PickedUp),
            "DELIVERED" => Some(OrderStatus::Delivered),
            "CANCELLED" | "CANCELED" => Some(OrderStatus::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, OrderStatus::Delivered | OrderStatus::Cancelled)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Customer,
    Restaurant,
    Rider,
    Admin,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Customer => "customer",
            Role::Restaurant => "restaurant",
            Role::Rider => "rider",
            Role::Admin => "admin",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "customer" => Some(Role::Customer),
            "restaurant" => Some(Role::Restaurant),
            "rider" => Some(Role::Rider),
            "admin" => Some(Role::Admin),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct TransitionContext {
    pub from: OrderStatus,
    pub to: OrderStatus,
    pub role: Role,
    pub payment_succeeded: bool,
    pub restaurant_already_accepted: bool,
    pub has_assigned_rider: bool,
    pub is_owner: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransitionOutcome {
    /// Normal transition advancing the state machine.
    Advance,
    /// Dual-compatible Pattern B payment gate: webhook already moved PLACED -> ACCEPTED,
    /// so the first explicit restaurant/admin ACCEPTED call stamps restaurant_accepted_at and returns 200.
    IdempotentAcceptAfterPayment,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransitionError {
    Forbidden(&'static str),
    PaymentRequired,
    NoRiderAssigned,
    InvalidTransition(String),
}

pub fn validate_transition(ctx: TransitionContext) -> Result<TransitionOutcome, TransitionError> {
    if ctx.from.is_terminal() {
        return Err(TransitionError::InvalidTransition(format!(
            "Order is in terminal state {} and cannot transition to {}",
            ctx.from.as_str(),
            ctx.to.as_str()
        )));
    }

    match (ctx.from, ctx.to) {
        (OrderStatus::Placed, OrderStatus::Accepted) => {
            if !matches!(ctx.role, Role::Restaurant | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the owning restaurant or admin can accept an order",
                ));
            }
            if ctx.role == Role::Restaurant && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Restaurant cannot modify another restaurant's order",
                ));
            }
            if !ctx.payment_succeeded {
                return Err(TransitionError::PaymentRequired);
            }
            Ok(TransitionOutcome::Advance)
        }
        (OrderStatus::Accepted, OrderStatus::Accepted) => {
            if !matches!(ctx.role, Role::Restaurant | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the owning restaurant or admin can accept an order",
                ));
            }
            if ctx.role == Role::Restaurant && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Restaurant cannot modify another restaurant's order",
                ));
            }
            if ctx.payment_succeeded && !ctx.restaurant_already_accepted {
                Ok(TransitionOutcome::IdempotentAcceptAfterPayment)
            } else {
                Err(TransitionError::InvalidTransition(
                    "Order has already been accepted".to_string(),
                ))
            }
        }
        (OrderStatus::Accepted, OrderStatus::Ready) => {
            if !matches!(ctx.role, Role::Restaurant | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the owning restaurant or admin can mark an order READY",
                ));
            }
            if ctx.role == Role::Restaurant && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Restaurant cannot modify another restaurant's order",
                ));
            }
            Ok(TransitionOutcome::Advance)
        }
        (OrderStatus::Ready, OrderStatus::PickedUp) => {
            if !matches!(ctx.role, Role::Rider | Role::Restaurant | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the assigned rider, restaurant, or admin can mark an order PICKED_UP",
                ));
            }
            if ctx.role != Role::Admin && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Caller does not own or is not assigned to this order",
                ));
            }
            if !ctx.has_assigned_rider {
                return Err(TransitionError::NoRiderAssigned);
            }
            Ok(TransitionOutcome::Advance)
        }
        (OrderStatus::PickedUp, OrderStatus::Delivered) => {
            if !matches!(ctx.role, Role::Rider | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the assigned rider or admin can mark an order DELIVERED",
                ));
            }
            if ctx.role == Role::Rider && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Rider is not assigned to this order",
                ));
            }
            Ok(TransitionOutcome::Advance)
        }
        (OrderStatus::Placed | OrderStatus::Accepted, OrderStatus::Cancelled) => {
            if !matches!(ctx.role, Role::Customer | Role::Restaurant | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the customer, restaurant, or admin can cancel this order",
                ));
            }
            if ctx.role != Role::Admin && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Caller cannot cancel another user's order",
                ));
            }
            Ok(TransitionOutcome::Advance)
        }
        (OrderStatus::Ready, OrderStatus::Cancelled) => {
            if !matches!(ctx.role, Role::Restaurant | Role::Admin) {
                return Err(TransitionError::Forbidden(
                    "Only the owning restaurant or admin can cancel a READY order",
                ));
            }
            if ctx.role == Role::Restaurant && !ctx.is_owner {
                return Err(TransitionError::Forbidden(
                    "Restaurant cannot cancel another restaurant's order",
                ));
            }
            Ok(TransitionOutcome::Advance)
        }
        (from, to) => Err(TransitionError::InvalidTransition(format!(
            "Illegal transition from {} to {}",
            from.as_str(),
            to.as_str()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payment_gate_allows_dual_pattern_a_and_b() {
        // Unpaid PLACED -> ACCEPTED rejected
        let err = validate_transition(TransitionContext {
            from: OrderStatus::Placed,
            to: OrderStatus::Accepted,
            role: Role::Restaurant,
            payment_succeeded: false,
            restaurant_already_accepted: false,
            has_assigned_rider: false,
            is_owner: true,
        });
        assert_eq!(err, Err(TransitionError::PaymentRequired));

        // First explicit ACCEPTED after webhook auto-accept succeeds idempotently
        let ok = validate_transition(TransitionContext {
            from: OrderStatus::Accepted,
            to: OrderStatus::Accepted,
            role: Role::Restaurant,
            payment_succeeded: true,
            restaurant_already_accepted: false,
            has_assigned_rider: false,
            is_owner: true,
        });
        assert_eq!(ok, Ok(TransitionOutcome::IdempotentAcceptAfterPayment));

        // Second explicit ACCEPTED rejected
        let dup = validate_transition(TransitionContext {
            from: OrderStatus::Accepted,
            to: OrderStatus::Accepted,
            role: Role::Restaurant,
            payment_succeeded: true,
            restaurant_already_accepted: true,
            has_assigned_rider: false,
            is_owner: true,
        });
        assert!(matches!(dup, Err(TransitionError::InvalidTransition(_))));
    }

    #[test]
    fn picked_up_cannot_cancel_and_delivered_is_terminal() {
        let cancel_in_transit = validate_transition(TransitionContext {
            from: OrderStatus::PickedUp,
            to: OrderStatus::Cancelled,
            role: Role::Admin,
            payment_succeeded: true,
            restaurant_already_accepted: true,
            has_assigned_rider: true,
            is_owner: true,
        });
        assert!(matches!(
            cancel_in_transit,
            Err(TransitionError::InvalidTransition(_))
        ));

        let delivered = validate_transition(TransitionContext {
            from: OrderStatus::Delivered,
            to: OrderStatus::Cancelled,
            role: Role::Admin,
            payment_succeeded: true,
            restaurant_already_accepted: true,
            has_assigned_rider: true,
            is_owner: true,
        });
        assert!(matches!(
            delivered,
            Err(TransitionError::InvalidTransition(_))
        ));
    }
}
