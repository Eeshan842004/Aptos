"""Allocator tests: the PDF worked examples, determinism, budgets, and a
property test proving the branch-and-bound equals brute force."""
from __future__ import annotations

import itertools

from hypothesis import given, settings
from hypothesis import strategies as st

from app.allocator import (
    Infeasible,
    NodeStock,
    Plan,
    allocate,
    greedy_nearest_per_line,
    greedy_set_cover,
    shipment_lower_bound,
)


def km(x: float) -> int:
    return int(x * 1000)


def test_pdf_fewest_shipments_beats_nearest_per_line():
    # Order 1xA 1xB 1xC. W1 (10 km) has A,B; S7 (5 km) has C; W2 (40 km) has A,B,C.
    nodes = [
        NodeStock("W1", km(10), {"A": 5, "B": 5}),
        NodeStock("S7", km(5), {"C": 5}),
        NodeStock("W2", km(40), {"A": 5, "B": 5, "C": 5}),
    ]
    demand = {"A": 1, "B": 1, "C": 1}
    plan = allocate(demand, nodes)
    assert isinstance(plan, Plan)
    assert plan.nodes == ("W2",)
    assert plan.shipments == 1 and plan.stats.proven_optimal

    greedy = greedy_nearest_per_line(demand, nodes)
    assert set(greedy.nodes) == {"W1", "S7"}       # the wrong answer the PDF describes


def test_pdf_safety_stock_example_is_respected_via_available():
    # S7 has 3 of A with safety 2 -> only 1 available online. A request for 2 must go elsewhere.
    nodes = [NodeStock("S7", km(5), {"A": 3 - 2}), NodeStock("W1", km(30), {"A": 10})]
    plan = allocate({"A": 2}, nodes)
    assert plan.nodes == ("W1",)


def test_split_line_when_no_single_node_has_enough():
    nodes = [NodeStock("N1", 100, {"A": 3}), NodeStock("N2", 200, {"A": 3}), NodeStock("N3", 900, {"A": 3})]
    plan = allocate({"A": 5}, nodes)
    assert plan.shipments == 2
    assert plan.nodes == ("N1", "N2")
    assert sum(a.qty for a in plan.assignments) == 5


def test_infeasible_reports_shortage():
    res = allocate({"A": 4, "B": 1}, [NodeStock("N1", 1, {"A": 3, "B": 1})])
    assert isinstance(res, Infeasible)
    assert res.shortages == {"A": {"requested": 4, "available": 3}}


def test_prefers_shorter_distance_at_equal_shipments():
    nodes = [NodeStock("FAR", 900, {"A": 1, "B": 1}), NodeStock("NEAR", 100, {"A": 1, "B": 1})]
    assert allocate({"A": 1, "B": 1}, nodes).nodes == ("NEAR",)


def test_tie_break_is_by_node_id_and_deterministic():
    nodes = [NodeStock("Z", 100, {"A": 1}), NodeStock("M", 100, {"A": 1}), NodeStock("B", 100, {"A": 1})]
    results = {allocate({"A": 1}, nodes).nodes for _ in range(200)}
    assert results == {("B",)}


def test_lower_bound():
    nodes = [NodeStock("a", 1, {"X": 2}), NodeStock("b", 1, {"X": 2}), NodeStock("c", 1, {"X": 1})]
    assert shipment_lower_bound({"X": 5}, nodes) == 3


def test_budget_exhaustion_falls_back_but_never_worse_than_greedy():
    # Many near-identical nodes: tiny budget forces truncation.
    nodes = [NodeStock(f"N{i:03}", 1000 + i, {"A": 1, "B": 1 if i % 2 else 0, "C": 1 if i % 3 == 0 else 0}) for i in range(60)]
    demand = {"A": 7, "B": 5, "C": 4}
    plan = allocate(demand, nodes, max_expansions=5, time_limit_ms=1000)
    assert not plan.stats.proven_optimal
    assert plan.stats.truncated_reason == "max_expansions"
    g = greedy_set_cover(demand, nodes)
    assert (plan.shipments, plan.total_distance_m) <= (g.shipments, g.total_distance_m)
    assert sum(a.qty for a in plan.assignments) == sum(demand.values())


# ------------------------------------------------------------------ property test vs brute force

def brute_force(demand, nodes):
    best = None
    for k in range(1, len(nodes) + 1):
        for combo in itertools.combinations(nodes, k):
            if all(sum(n.available.get(s, 0) for n in combo) >= q for s, q in demand.items()):
                key = (k, sum(n.distance_m for n in combo), tuple(sorted(n.node_id for n in combo)))
                if best is None or key < best:
                    best = key
        if best is not None:
            return best
    return None


node_strategy = st.lists(
    st.tuples(
        st.integers(min_value=0, max_value=50),                         # distance
        st.dictionaries(st.sampled_from("ABCD"), st.integers(0, 3), max_size=4),
    ),
    min_size=1,
    max_size=8,
)
demand_strategy = st.dictionaries(st.sampled_from("ABCD"), st.integers(1, 4), min_size=1, max_size=4)


@settings(max_examples=400, deadline=None)
@given(raw_nodes=node_strategy, demand=demand_strategy)
def test_exact_search_matches_brute_force(raw_nodes, demand):
    nodes = [NodeStock(f"n{i}", d, av) for i, (d, av) in enumerate(raw_nodes)]
    expected = brute_force(demand, nodes)
    got = allocate(demand, nodes, max_expansions=10**7, time_limit_ms=10**6)
    if expected is None:
        assert isinstance(got, Infeasible)
        return
    assert isinstance(got, Plan) and got.stats.proven_optimal
    assert (got.shipments, got.total_distance_m, tuple(sorted(got.nodes))) == expected
    # assignments satisfy demand exactly and never exceed node supply
    for s, q in demand.items():
        assert sum(a.qty for a in got.assignments if a.sku == s) == q
    supply = {(n.node_id, s): v for n in nodes for s, v in n.available.items()}
    for a in got.assignments:
        assert a.qty <= supply[(a.node_id, a.sku)]


@settings(max_examples=300, deadline=None)
@given(raw_nodes=node_strategy, demand=demand_strategy)
def test_never_more_shipments_than_greedy(raw_nodes, demand):
    nodes = [NodeStock(f"n{i}", d, av) for i, (d, av) in enumerate(raw_nodes)]
    got = allocate(demand, nodes)
    g = greedy_nearest_per_line(demand, nodes)
    if isinstance(got, Infeasible):
        assert isinstance(g, Infeasible)
    else:
        assert got.shipments <= g.shipments


@settings(max_examples=300, deadline=None)
@given(raw_nodes=node_strategy, demand=demand_strategy, budget=st.integers(1, 6))
def test_budget_fallback_never_worse_than_either_greedy(raw_nodes, demand, budget):
    nodes = [NodeStock(f"n{i}", d, av) for i, (d, av) in enumerate(raw_nodes)]
    got = allocate(demand, nodes, max_expansions=budget, time_limit_ms=10**6)
    if isinstance(got, Infeasible):
        return
    for baseline in (greedy_nearest_per_line(demand, nodes), greedy_set_cover(demand, nodes)):
        assert (got.shipments, got.total_distance_m) <= (baseline.shipments, baseline.total_distance_m)
