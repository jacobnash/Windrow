"""discovery without a network: how values read (a schedule's AnyAtomic) and how a big object-list is read."""
from bacpypes3.constructeddata import AnyAtomic
from bacpypes3.primitivedata import Enumerated, Real

from windrow.discovery import raw_value


def test_any_atomic_is_its_value():
    assert raw_value(AnyAtomic(Real(72.5))) == 72.5
    assert raw_value(AnyAtomic(Enumerated(1))) == "1"  # enumerations as text, like every other value


def test_a_device_that_cannot_segment_gives_its_object_list_one_entry_at_a_time():
    """The whole object-list aborts (segmentation-not-supported): its length, then each entry."""
    import asyncio

    from bacpypes3.apdu import AbortPDU, AbortReason

    from windrow.discovery import _object_list

    objects = [("device", 9), ("analog-value", 1), ("analog-value", 2), ("binary-value", 1)]
    asked = []

    class App:
        async def read_property(self, address, objid, prop, array_index=None):
            asked.append(array_index)
            if array_index is None:
                raise AbortPDU(reason=AbortReason.segmentationNotSupported)
            return len(objects) if array_index == 0 else objects[array_index - 1]

    assert asyncio.run(_object_list(App(), "2001:5", 9)) == objects
    assert asked == [None, 0, 1, 2, 3, 4]


def test_another_refusal_is_not_retried_element_by_element():
    import asyncio

    import pytest
    from bacpypes3.apdu import AbortPDU, AbortReason

    from windrow.discovery import _object_list

    class App:
        async def read_property(self, address, objid, prop, array_index=None):
            raise AbortPDU(reason=AbortReason.other)

    with pytest.raises(RuntimeError, match="refused reading device,9's object-list"):
        asyncio.run(_object_list(App(), "10.0.0.9", 9))
