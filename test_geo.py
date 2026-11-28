import os
import sys

sys.path.insert(0, os.path.dirname(__file__))

from geo import (haversine_m, point_in_polygon,
                            point_to_polyline_m)
from simulator import OPERATING_AREA, WAREHOUSE, ROUTES


def test_haversine_known_distance():
    # Pasar Kemis -> Tangerang city is roughly 7-8 km
    d = haversine_m(WAREHOUSE, (-6.178, 106.640))
    assert 6_000 < d < 10_000


def test_point_in_polygon():
    assert point_in_polygon(WAREHOUSE, OPERATING_AREA)
    assert point_in_polygon((-6.200, 106.690), OPERATING_AREA)
    assert not point_in_polygon((-6.055, 106.660), OPERATING_AREA)  # TRK-03 escape point
    assert not point_in_polygon((-6.400, 106.600), OPERATING_AREA)


def test_point_to_polyline():
    route = ROUTES["R-A"]
    assert point_to_polyline_m(route[1], route) < 1.0
    far = (-6.100, 106.640)
    assert point_to_polyline_m(far, route) > 3_000
