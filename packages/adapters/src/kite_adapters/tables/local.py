import threading
from collections import OrderedDict
from typing import Any

from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.table import CommitTableResponse, Table
from pyiceberg.table.metadata import TableMetadata

_KEPT = 64  # descriptions of tables; one with a thousand snapshots takes a tenth of a second to read


class LocalCatalog(SqlCatalog):
    """Remembers the descriptions of tables. Each commit writes a new file and none is ever changed, so the one that the
    catalog names now is read once, by whichever of the many reads and writes comes first."""

    def __init__(self, name: str, **properties: str) -> None:
        super().__init__(name, **properties)
        self._known: OrderedDict[str, TableMetadata] = OrderedDict()
        self._knowing = threading.Lock()

    def _convert_orm_to_iceberg(self, orm_table: Any) -> Table:
        place = orm_table.metadata_location
        with self._knowing:
            known = self._known.get(place)
        if known is None:
            table = super()._convert_orm_to_iceberg(orm_table)
            self._keep(place, table.metadata)
            return table
        name = (*Catalog.identifier_to_tuple(orm_table.table_namespace), orm_table.table_name)
        return Table(name, known, place, self._load_file_io(known.properties, place), self)

    def commit_table(self, table: Table, requirements: Any, updates: Any) -> CommitTableResponse:
        done = super().commit_table(table, requirements, updates)
        self._keep(done.metadata_location, done.metadata)
        return done

    def _keep(self, place: str, metadata: TableMetadata) -> None:
        with self._knowing:
            self._known[place] = metadata
            while len(self._known) > _KEPT:
                self._known.popitem(last=False)
