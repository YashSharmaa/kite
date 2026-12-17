from kite_kernel import Invalid, adapter, component

from kite_process.ports import OcelCodec


@component(provides=(OcelCodec,))
@adapter(OcelCodec, "rust", vendor="kite")
class RustOcelCodec:
    """The `kite_kernels` extension."""

    def convert(self, data: bytes, source: str, target: str) -> bytes:
        from kite_kernels import convert_ocel

        try:
            return convert_ocel(data, source, target)
        except ValueError as e:
            raise Invalid(f"not a valid OCEL 2.0 log: {e}") from e
