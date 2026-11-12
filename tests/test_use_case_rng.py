"""Unit tests of the own random generators of the use cases (``r4mu_geolis.use_case._stream_rng``)."""
import numpy as np

from r4mu_geolis import use_case


def _draw(uc_dict, stream):
    return use_case._stream_rng(uc_dict, stream).random(5)


def test_stream_rng_is_reproducible_and_independent_of_other_generators():
    uc_dict = {"seed": 1, "ags": "08111000", "random_seed": np.random.default_rng(0)}
    first = _draw(uc_dict, use_case.WORK_OFFICE_RNG_STREAM)
    uc_dict["random_seed"].random(1000)  # other use cases consuming random numbers must not matter
    np.random.seed(123)                   # nor the global numpy state
    assert np.array_equal(first, _draw(uc_dict, use_case.WORK_OFFICE_RNG_STREAM))


def test_stream_rng_differs_per_stream_and_gemeinde():
    base = {"seed": 1, "ags": "08111000"}
    assert not np.array_equal(_draw(base, use_case.RETAIL_RNG_STREAM), _draw(base, use_case.WORK_OFFICE_RNG_STREAM))
    assert not np.array_equal(_draw(base, 2), _draw({"seed": 1, "ags": "08115001"}, 2))


def test_stream_rng_without_ags_uses_the_plain_seed():
    assert np.array_equal(_draw({"seed": 7}, 2), np.random.default_rng(7).random(5))
