"""Everything this package registers."""

from importlib import import_module

from kite_kernel import Container

from . import codes, collision, criteria, index, meanings, messages, ontology, service, taxonomy, verify


def _own_tables() -> None:
    """Federated queries read value-set membership where the fabric is installed: semantic does not need it for that."""
    try:
        import_module(f"{__package__}.own")
    except ModuleNotFoundError as e:
        if e.name != "kite_fabric":
            raise


_own_tables()


def check(container: Container) -> list[tuple[str, str]]:
    """What `kite check` says about who sees what."""
    sight = meanings.VocabularySight
    if sight in container.bindings or sight in container.factories:
        return []
    return [
        (
            "warning",
            "no VocabularySight is installed: semantic.meaning and its codes show every namespace's words, concepts "
            "and value sets to every caller",
        )
    ]


__all__ = [
    "check",
    "codes",
    "collision",
    "criteria",
    "index",
    "meanings",
    "messages",
    "ontology",
    "service",
    "taxonomy",
    "verify",
]
