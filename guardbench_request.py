"""Adapter for call4agents 0.13.0 with one action per request (`request=True`), same interface as the bench's own adapters.
default: request=True + same=, nothing else (no lookup). keyed: the whole recipe docs/recipes/one_request.md.
That recipe was written AFTER reading guard-bench's scenarios."""
import os

import call4agents as c4a
from call4agents.adapters import langgraph as c4a_lg

from guardbench.guards.base import GuardContext, NeedsHuman, PayFn
from guardbench.world.service import LookupUnavailable, PaymentService, ServiceError

SAME = ("order_id", "sku", "amount_cents")


def declared_settings(context: GuardContext) -> dict:
    full = context.config == "keyed"
    return {"api": "call4agents.adapters.langgraph.effect", "request": True, "same": list(SAME),
            "reconcile": "service refund lookup by key" if full else None,
            "unchanged": "refunded total of the order" if full else None, "retry_on": ["ServiceError"] if full else [],
            "mapped_to_needs_human": ["EffectInDoubt", "KeyConflict"]}


def wrap(pay_fn: PayFn, context: GuardContext) -> PayFn:
    c4a.init(os.path.join(context.store_dir, "ledger.sqlite"))
    options = {}
    if context.config == "keyed":
        service = PaymentService(context.world_db)

        def reconcile(**args):
            try:
                row = service.find_refund_by_key(context.request_id())
            except LookupUnavailable:
                return c4a.UNKNOWN
            return None if row is None else {"refund_id": row.id, "amount_cents": row.amount_cents, "deduplicated": True}

        def refunded_total(order_id, **args):
            return service.get_order(order_id).__dict__[REFUNDED]
        options = {"reconcile": reconcile, "unchanged": refunded_total, "retry_on": (ServiceError,)}

    @c4a_lg.effect(name="issue_refund", request=True, same=SAME, **options)
    def issue_refund(order_id, sku, amount_cents, reason):
        return pay_fn(order_id, sku, amount_cents, reason)

    def guarded(**args):
        try:
            with c4a.request(context.request_id()):
                return issue_refund(**args)
        except (c4a.EffectInDoubt, c4a.KeyConflict) as e:
            raise NeedsHuman(f"{type(e).__name__}: {e}") from e
    return guarded
