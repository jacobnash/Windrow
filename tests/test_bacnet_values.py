from bacpypes3.basetypes import BinaryPV

from windrow.bacnet_values import normalize_value


def test_enumerated_becomes_string_not_raw_int():
    # BinaryPV subclasses int - this is the exact bug that cost hours in
    # the Haxall integration (silent int serialization instead of "active")
    assert normalize_value(BinaryPV("active")) == "active"
    assert isinstance(normalize_value(BinaryPV("active")), str)


def test_plain_types_pass_through_unchanged():
    assert normalize_value(71.0) == 71.0
    assert normalize_value(71) == 71
    assert normalize_value("active") == "active"
    assert normalize_value(True) is True
    assert normalize_value(None) is None


def test_unknown_type_falls_back_to_str():
    class Weird:
        def __str__(self):
            return "weird-value"

    assert normalize_value(Weird()) == "weird-value"


def test_a_single_precision_real_reads_as_its_decimal():
    """A BACnet Real is 32-bit: a COV notification's 69.46 decodes as 69.45999908447266."""
    import struct

    from bacpypes3.primitivedata import Real

    from windrow.bacnet_values import normalize_value

    as_sent = struct.unpack("f", struct.pack("f", 69.46))[0]
    assert normalize_value(Real(as_sent)) == 69.46
    assert normalize_value(Real(72.0)) == 72.0
    assert normalize_value(1.1) == 1.1  # a plain float (Modbus, a double) is left alone
