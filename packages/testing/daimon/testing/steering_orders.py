"""The causal orders a running reply's follow-up can observe."""

from itertools import permutations


def offer_orders() -> list[tuple[str, bool, tuple[str, ...]]]:
    orders: list[tuple[str, bool, tuple[str, ...]]] = []
    for route in ("stream", "replay", "none"):
        for answer_lost in (False, True):
            events = (
                ("answer", "complete", "window")
                if route == "none"
                else ("answer", "taken", "complete", "window")
            )
            for order in permutations(events):
                if order.index("complete") > order.index("window"):
                    continue
                if route != "none" and order.index("taken") > order.index("complete"):
                    continue  # the turn's fence has ended; it cannot journal a new input
                orders.append((route, answer_lost, order))
    return orders
