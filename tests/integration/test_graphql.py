"""GraphQL API end to end: authentication, isolation, validation, limits and results."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from runcloud_auth.testing import TestIdentityProvider
from tests import events as ev
from tests.conftest import SettingsFactory

pytestmark = pytest.mark.integration
NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)
MON = date(2026, 11, 2)

OVERVIEW = """
query {
  progressOverview {
    today hasData
    thisWeek { weekStart runCount distanceM averagePaceSPerKm }
    previousWeek { weekStart runCount }
    adherenceLast4Weeks { eligibleWorkouts completedWorkouts adherencePct definition }
    sync { state message pendingEvents }
  }
}
"""

DASHBOARD = """
query Dashboard($from: Date!, $to: Date!) {
  weeklyProgress(from: $from, to: $to) { weekStart runCount distanceM averagePaceSPerKm }
  monthlyProgress(from: $from, to: $to) { year month distanceM distanceChangePct }
  paceTrend(from: $from, to: $to, period: WEEK) { periodStart averagePaceSPerKm }
  trainingAdherence(from: $from, to: $to) {
    eligibleWorkouts completedWorkouts missedWorkouts adherencePct
  }
  plannedVsActual(from: $from, to: $to) {
    weekStart plannedDistanceM actualDistanceM completedDifferentDistance unplannedRuns
  }
  runningFrequency(from: $from, to: $to) { runs weeksWithRuns currentStreakWeeks }
  activities(from: $from, to: $to, limit: 5) {
    total items { activityId localDate distanceM paceSPerKm matchedWorkoutType }
  }
}
"""


@pytest.fixture
def api(
    sessions, pg_url: str, make_settings: SettingsFactory, idp: TestIdentityProvider
) -> Iterator[TestClient]:
    app = create_app(
        make_settings(database_url=pg_url), auth_transport=idp.transport(), now=lambda: NOW
    )
    with TestClient(app) as client:
        yield client


def gql(client, idp, query, variables=None, *, oid=None):
    token = idp.issue_token(object_id=oid)
    return client.post(
        "/graphql",
        json={"query": query, "variables": variables or {}},
        headers={"Authorization": f"Bearer {token}"},
    )


def test_unauthenticated_requests_are_rejected_before_graphql(api):
    response = api.post("/graphql", json={"query": "{ syncStatus { state } }"})
    assert response.status_code == 401
    response = api.post(
        "/graphql",
        json={"query": "{ syncStatus { state } }"},
        headers={"Authorization": "Bearer not-a-token"},
    )
    assert response.status_code == 401


def test_dashboard_queries_return_the_users_own_analytics(api, idp, apply):
    oid = str(uuid.uuid4())
    user = f"{idp.tenant_id}:{oid}"
    tempo = ev.workout(MON + timedelta(days=2), type_="tempo", distance_m=10_000)
    missed = ev.workout(MON + timedelta(days=4), distance_m=6000)
    plan = ev.Plan(user, MON, [tempo, missed])
    apply(plan.created())
    apply(plan.activated(datetime(2026, 11, 1, tzinfo=UTC)))
    run = ev.activity(user, MON + timedelta(days=2), distance_m=12_000, moving_s=3600)
    apply(run)
    apply(plan.matched(tempo["id"], run["payload"]["activity"]["activity_id"]), ev.WORKOUTS)
    apply(ev.activity(user, date(2026, 11, 18), distance_m=5000, moving_s=1500))
    # Another user's data must never appear.
    apply(ev.activity(ev.user_key(), MON, distance_m=42_000))

    response = gql(api, idp, DASHBOARD, {"from": "2026-11-01", "to": "2026-11-22"}, oid=oid)
    assert response.status_code == 200, response.text
    body = response.json()
    assert "errors" not in body, body
    data = body["data"]
    weeks = data["weeklyProgress"]
    assert [w["weekStart"] for w in weeks] == [
        "2026-10-26",
        "2026-11-02",
        "2026-11-09",
        "2026-11-16",
    ]
    assert weeks[1]["distanceM"] == 12_000 and weeks[1]["averagePaceSPerKm"] == 300.0
    assert weeks[2]["runCount"] == 0 and weeks[2]["averagePaceSPerKm"] is None
    assert data["monthlyProgress"][0]["distanceM"] == 17_000
    assert data["trainingAdherence"] == {
        "eligibleWorkouts": 2,
        "completedWorkouts": 1,
        "missedWorkouts": 1,
        "adherencePct": 50.0,
    }
    week = data["plannedVsActual"][1]
    assert week["completedDifferentDistance"] == 1 and week["unplannedRuns"] == 0
    assert data["plannedVsActual"][3]["unplannedRuns"] == 1
    assert data["runningFrequency"] == {"runs": 2, "weeksWithRuns": 2, "currentStreakWeeks": 1}
    assert data["activities"]["total"] == 2
    assert data["activities"]["items"][1]["matchedWorkoutType"] == "tempo"

    overview = gql(api, idp, OVERVIEW, oid=oid).json()["data"]["progressOverview"]
    assert overview["today"] == "2026-11-20" and overview["hasData"] is True
    assert overview["thisWeek"]["weekStart"] == "2026-11-16"
    assert overview["thisWeek"]["distanceM"] == 5000
    assert overview["adherenceLast4Weeks"]["adherencePct"] == 50.0
    assert overview["sync"]["state"] == "stalled"  # no worker in this test


def test_a_new_user_gets_empty_analytics_not_errors(api, idp):
    body = gql(api, idp, OVERVIEW).json()
    overview = body["data"]["progressOverview"]
    assert overview["hasData"] is False
    assert overview["thisWeek"]["runCount"] == 0
    assert overview["thisWeek"]["averagePaceSPerKm"] is None
    assert overview["adherenceLast4Weeks"]["adherencePct"] is None


@pytest.mark.parametrize(
    ("variables", "message"),
    [
        ({"from": "2026-11-10", "to": "2026-11-01"}, "on or after"),
        ({"from": "2020-01-01", "to": "2026-11-01"}, "at most 731 days"),
    ],
)
def test_invalid_ranges_are_bad_user_input(api, idp, variables, message):
    query = "query($from: Date!, $to: Date!) { weeklyProgress(from: $from, to: $to) { runCount } }"
    body = gql(api, idp, query, variables).json()
    assert body["data"] is None
    assert message in body["errors"][0]["message"]
    assert body["errors"][0]["extensions"]["code"] == "BAD_USER_INPUT"


def test_pagination_bounds(api, idp):
    query = '{ activities(from: "2026-11-01", to: "2026-11-02", limit: 1000) { total } }'
    body = gql(api, idp, query).json()
    assert body["errors"][0]["extensions"]["code"] == "BAD_USER_INPUT"


def test_malformed_query_and_limits(api, idp):
    assert "errors" in gql(api, idp, "{ weeklyProgress(").json()
    aliases = "{ " + " ".join(f"a{i}: syncStatus {{ state }}" for i in range(20)) + " }"
    body = gql(api, idp, aliases).json()
    assert "aliases" in body["errors"][0]["message"].lower()
    huge = "{ syncStatus { " + " ".join(["state"] * 3000) + " } }"
    assert "token" in gql(api, idp, huge).json()["errors"][0]["message"].lower()
    # There is nothing to mutate and no user argument to spoof.
    body = gql(api, idp, 'mutation { x(userKey: "t:o") }').json()
    assert body["errors"]
    body = gql(api, idp, '{ syncStatus(userKey: "t:o") { state } }').json()
    assert "Unknown argument" in body["errors"][0]["message"]


def test_get_requests_and_unexpected_errors(api, idp, monkeypatch):
    token = idp.issue_token()
    response = api.get(
        "/graphql",
        params={"query": "{ syncStatus { state } }"},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert response.status_code in (400, 405)

    from app.services import analytics

    def boom(*args, **kwargs):
        raise RuntimeError("internal detail: password=hunter2")

    monkeypatch.setattr(analytics, "sync_status", boom)
    body = gql(api, idp, "{ syncStatus { state } }").json()
    assert body["errors"][0]["message"] == "Unexpected error."
    assert body["errors"][0]["extensions"] == {"code": "INTERNAL"}
    assert "hunter2" not in str(body)


def test_introspection_is_disabled_in_production(
    sessions, pg_url, make_settings, idp: TestIdentityProvider
):
    query = "{ __schema { queryType { name } } }"
    for env, allowed in (("test", True), ("prod", False)):
        settings = make_settings(database_url=pg_url, app_env=env)
        with TestClient(create_app(settings, auth_transport=idp.transport())) as client:
            body = gql(client, idp, query).json()
        assert ("errors" not in body) is allowed, (env, body)
