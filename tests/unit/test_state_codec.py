from hypothesis import given
from hypothesis import strategies as st

from tests.drivers import auth, settle
from weir.core.account import AccountState
from weir.core.codec import decode_account, decode_recon, encode_account, encode_recon
from weir.core.model import Auth, Event, Settle
from weir.core.recon import ReconState

_auths = st.builds(
    Auth,
    st.text(min_size=1, max_size=4),
    st.text(min_size=1, max_size=4),
    st.text(min_size=1, max_size=4),
    st.text(min_size=1, max_size=4),
    st.integers(1, 10**9),
    st.just("USD"),
    st.integers(0, 2**40),
    st.integers(0, 2**40),
)
_settles = st.builds(
    Settle,
    st.text(min_size=1, max_size=4),
    st.text(min_size=1, max_size=4),
    st.text(min_size=1, max_size=4),
    st.integers(1, 10**9),
    st.just("USD"),
    st.integers(0, 2**40),
    st.integers(0, 2**40),
)
_events = st.one_of(_auths, _settles)
_account_states = st.builds(
    AccountState,
    st.lists(st.tuples(st.text(max_size=4), st.integers(0, 2**40)), max_size=5).map(tuple),
    st.lists(_events, max_size=4).map(tuple),
    st.lists(
        st.tuples(
            st.integers(0, 2**40), st.text(max_size=4), st.integers(1, 10**9), st.text(max_size=4)
        ),
        max_size=5,
    ).map(tuple),
)
_recon_states = st.builds(
    ReconState,
    st.one_of(st.none(), _auths),
    st.booleans(),
    st.one_of(st.none(), st.integers(0, 2**40)),
    st.lists(_events, max_size=4).map(tuple),
    st.lists(_settles, max_size=4).map(tuple),
)


@given(_account_states)
def test_account_round_trip_is_canonical(state: AccountState) -> None:
    data = encode_account(state)
    assert decode_account(data) == state
    assert encode_account(decode_account(data)) == data


@given(_recon_states)
def test_recon_round_trip_is_canonical(state: ReconState) -> None:
    data = encode_recon(state)
    assert decode_recon(data) == state
    assert encode_recon(decode_recon(data)) == data


def test_equal_states_have_equal_bytes() -> None:
    def build() -> AccountState:
        events: tuple[Event, ...] = (auth("a", 5), settle("s", "x", 6))
        return AccountState((("a", 5),), events, ((5, "a", 1000, "m1"),))

    assert encode_account(build()) == encode_account(build())
    assert encode_recon(ReconState(None, False, None, (), ())) == encode_recon(
        ReconState(None, False, None, (), ())
    )
