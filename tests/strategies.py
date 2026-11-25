from hypothesis import strategies as st

from weir.core.model import Auth, Settle

HOUR = 3_600_000
DAY = 86_400_000
BASE = 1_000_000_000

_OFFSETS = [0, 1, 999, 1000, 1001, HOUR - 1, HOUR, HOUR + 1, DAY - 1, DAY, DAY + 1, 2 * DAY]
_LAG = [0, 1000, 2000, 2001, 9000]
_AMOUNTS = [100, 1000, 1001, 5000, 5001, 20000, 499_999, 500_000]


@st.composite
def account_streams(draw: st.DrawFn) -> list[Auth]:
    """Auths for 1-3 accounts in arrival order, with ties, boundary gaps, late and duplicates."""
    accounts = [f"acct{i}" for i in range(draw(st.integers(1, 3)))]
    count = draw(st.integers(0, 40))
    out: list[Auth] = []
    for n in range(count):
        account_id = draw(st.sampled_from(accounts))
        # A small id pool per account makes repeated and conflicting event ids likely.
        event_id = f"{account_id}-{draw(st.integers(0, 14))}"
        event_time = BASE + draw(st.sampled_from(_OFFSETS)) + draw(st.integers(0, 2))
        out.append(
            Auth(
                event_id,
                f"auth-{n}",
                account_id,
                f"m{draw(st.integers(0, 6))}",
                draw(st.sampled_from(_AMOUNTS)),
                "USD",
                event_time,
                event_time + draw(st.sampled_from(_LAG)),
            )
        )
    return out


_W = 1000
_AT = [-3 * _W, -_W - 1, -_W, -_W + 1, 0, 1, _W - 1, _W, _W + 1, 3 * _W]


@st.composite
def recon_groups(draw: st.DrawFn) -> tuple[list[Auth], list[Settle]]:
    """One auth or none, 0-3 settlements around it, in arbitrary arrival order."""
    a_time = BASE
    has_auth = draw(st.booleans())
    auths: list[Auth] = []
    if has_auth:
        auths.append(Auth("a", "id1", "acct", "m1", 1000, "USD", a_time, a_time))
    settles = [
        Settle(
            f"s{i}",
            "id1",
            "acct",
            draw(st.sampled_from([1000, 1000, 900])),
            "USD",
            a_time + draw(st.sampled_from(_AT)),
            a_time,
        )
        for i in range(draw(st.integers(0, 3)))
    ]
    return auths, settles
