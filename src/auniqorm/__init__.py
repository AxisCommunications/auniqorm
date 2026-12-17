# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""aUniqORM - A lightweight Python ORM library with multi-database support."""

from auniqorm.collection import (
    BulkWriteResult,
    Collection,
    DeleteMany,
    DeleteOne,
    InsertOne,
    ReplaceOne,
    UpdateMany,
    UpdateOne,
    WriteRequest,
)
from auniqorm.columns import Column, ForeignKey, PrimaryKey
from auniqorm.connection import Database, dynamic_model
from auniqorm.exceptions import (
    AUniqORMError,
    BulkWriteError,
    ConnectionError,
    DriverNotFoundError,
    ExportTooLargeError,
    QueryError,
    SchemaMigrationError,
)
from auniqorm.export import SpooledExport, spool_export
from auniqorm.models import (
    Aggregate,
    AUniqORMBase,
    Avg,
    Count,
    F,
    ManyToMany,
    Max,
    Min,
    ModelRegistry,
    Q,
    RawSQL,
    Sum,
)
from auniqorm.schema import SchemaDiff, SchemaDiffResult

try:
    from auniqorm._version import __version__
except ModuleNotFoundError:  # editable install without build
    __version__ = "0.0.0-dev"
__all__ = [
    "Database",
    "Collection",
    "BulkWriteResult",
    "WriteRequest",
    "InsertOne",
    "UpdateOne",
    "UpdateMany",
    "ReplaceOne",
    "DeleteOne",
    "DeleteMany",
    "dynamic_model",
    "spool_export",
    "SpooledExport",
    "AUniqORMBase",
    "ModelRegistry",
    "Q",
    "RawSQL",
    "F",
    # Aggregates
    "Aggregate",
    "Count",
    "Sum",
    "Avg",
    "Min",
    "Max",
    # Relationships
    "ManyToMany",
    # Columns
    "Column",
    "PrimaryKey",
    "ForeignKey",
    # Schema
    "SchemaDiff",
    "SchemaDiffResult",
    # Exceptions
    "AUniqORMError",
    "BulkWriteError",
    "ConnectionError",
    "DriverNotFoundError",
    "QueryError",
    "ExportTooLargeError",
    "SchemaMigrationError",
]
