import pytest

from dags.common.extract import build_grid


BERLIN_BBOX = (13.28, 52.46, 13.57, 52.57)


@pytest.mark.parametrize("grid_steps", [5, 10, 20])
def test_grid_has_one_distinct_point_per_cell(grid_steps):
    points = build_grid(BERLIN_BBOX, grid_steps)

    assert len(points) == grid_steps**2
    assert len(set(points)) == len(points)
