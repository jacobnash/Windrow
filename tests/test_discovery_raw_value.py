"""discovery.raw_value: a schedule's present-value (an AnyAtomic) comes out as its value, not the object's repr."""
from bacpypes3.constructeddata import AnyAtomic
from bacpypes3.primitivedata import Enumerated, Real

from windrow.discovery import raw_value


def test_any_atomic_is_its_value():
    assert raw_value(AnyAtomic(Real(72.5))) == 72.5
    assert raw_value(AnyAtomic(Enumerated(1))) == "1"  # enumerations as text, like every other value
