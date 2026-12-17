from kite_fabric.errors import hushed
from kite_kernel import Invalid, KiteError


def value_error(kind: str, text: str) -> KiteError:
    return hushed(Invalid, f"{kind}: a value does not fit what the query does with it", text)
