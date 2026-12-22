"""Generate ``BaseData`` entities from SQLite table definitions."""

from __future__ import annotations

import argparse
import keyword
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence


@dataclass(frozen=True)
class ForeignKey:
    identifier: int
    table: str
    columns: tuple[tuple[str, str | None], ...]
    references_primary_key: bool


@dataclass(frozen=True)
class Column:
    name: str
    declared_type: str
    nullable: bool
    primary_key: bool
    default_sql: str | None
    auto_generated: bool
    foreign_key: ForeignKey | None


@dataclass(frozen=True)
class Table:
    name: str
    create_sql: str
    columns: tuple[Column, ...]


@dataclass(frozen=True)
class EntityField:
    name: str
    columns: tuple[Column, ...]
    reference_table: str | None


_BUILTIN_TYPES = {"Any", "bool", "bytes", "float", "int", "str"}


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _normalized_sql_type(declared_type: str) -> str:
    return re.sub(r"\s+", " ", declared_type.strip()).upper()


def _python_identifier(value: str) -> str:
    name = re.sub(r"\W", "_", value, flags=re.UNICODE)
    if not name:
        name = "_"
    if name[0].isdigit():
        name = "_" + name
    if keyword.iskeyword(name):
        name += "_"
    if not name.isidentifier():
        raise ValueError(f"Cannot convert {value!r} to a Python identifier")
    return name


def _class_name(value: str) -> str:
    words = re.findall(r"[^\W_]+", value, flags=re.UNICODE)
    name = "".join(word[:1].upper() + word[1:] for word in words) or "Table"
    if name[0].isdigit():
        name = "Table" + name
    if keyword.iskeyword(name):
        name += "Table"
    return name


def _is_wrapped_in_parentheses(value: str) -> bool:
    if not (value.startswith("(") and value.endswith(")")):
        return False
    depth = 0
    quote: str | None = None
    index = 0
    while index < len(value):
        char = value[index]
        if quote:
            if char == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
        elif char in ("'", '"'):
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0 and index != len(value) - 1:
                return False
        index += 1
    return depth == 0


def _parse_sqlite_literal(value: str | None) -> tuple[Any, bool]:
    """Return a Python literal and whether SQLite should evaluate the default."""
    if value is None:
        return None, False

    expression = value.strip()
    while _is_wrapped_in_parentheses(expression):
        expression = expression[1:-1].strip()

    upper_expression = expression.upper()
    if upper_expression == "NULL":
        return None, False
    if upper_expression in ("TRUE", "FALSE"):
        return upper_expression == "TRUE", False
    if re.fullmatch(r"[+-]?\d+", expression):
        return int(expression), False
    if re.fullmatch(r"[+-]?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?", expression):
        return float(expression), False
    if len(expression) >= 2 and expression[0] == "'" and expression[-1] == "'":
        return expression[1:-1].replace("''", "'"), False
    if len(expression) >= 2 and expression[0] == '"' and expression[-1] == '"':
        return expression[1:-1].replace('""', '"'), False
    blob = re.fullmatch(r"[xX]'([0-9a-fA-F]*)'", expression)
    if blob:
        return bytes.fromhex(blob.group(1)), False

    return None, True


def _read_tables(database_path: Path) -> list[Table]:
    if not database_path.is_file():
        raise FileNotFoundError(f"SQLite database does not exist: {database_path}")

    connection = sqlite3.connect(str(database_path))
    try:
        table_rows = connection.execute(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        tables = []
        for table_name, create_sql in table_rows:
            table_sql = create_sql or ""
            column_rows = connection.execute(
                f"PRAGMA table_info({_quote_identifier(table_name)})"
            ).fetchall()
            foreign_key_rows = connection.execute(
                f"PRAGMA foreign_key_list({_quote_identifier(table_name)})"
            ).fetchall()

            grouped_foreign_keys: dict[int, list[tuple[int, str, str | None]]] = {}
            for row in foreign_key_rows:
                grouped_foreign_keys.setdefault(row[0], []).append((row[1], row[3], row[4]))
            foreign_keys = {}
            for identifier, columns in grouped_foreign_keys.items():
                target_table = next(row[2] for row in foreign_key_rows if row[0] == identifier)
                ordered_columns = sorted(columns)
                target_pk_rows = connection.execute(
                    f"PRAGMA table_info({_quote_identifier(target_table)})"
                ).fetchall()
                target_primary_key = tuple(
                    row[1] for row in sorted(target_pk_rows, key=lambda row: row[5]) if row[5]
                )
                if any(target is None for _, _, target in ordered_columns) and not target_primary_key:
                    raise ValueError(
                        f"Foreign key in {table_name!r} omits target columns, but {target_table!r} "
                        "has no primary key"
                    )
                target_columns = tuple(
                    target if target is not None else target_primary_key[index]
                    for index, (_, _, target) in enumerate(ordered_columns)
                )
                foreign_keys[identifier] = ForeignKey(
                    identifier,
                    target_table,
                    tuple((source, target) for _, source, target in ordered_columns),
                    bool(target_primary_key) and target_columns == target_primary_key,
                )
            foreign_key_by_column = {
                source: foreign_key
                for foreign_key in foreign_keys.values()
                for source, _ in foreign_key.columns
            }
            primary_key_count = sum(1 for row in column_rows if row[5])
            without_rowid = "WITHOUT ROWID" in table_sql.upper()

            columns = []
            for row in column_rows:
                _, column_name, declared_type, not_null, default_sql, primary_key_order = row
                is_primary_key = primary_key_order > 0
                is_integer_rowid = (
                        primary_key_count == 1
                        and is_primary_key
                        and _normalized_sql_type(declared_type) == "INTEGER"
                        and not without_rowid
                )
                default_value, default_is_database_managed = _parse_sqlite_literal(default_sql)
                columns.append(
                    Column(
                        name=column_name,
                        declared_type=declared_type or "",
                        nullable=not bool(not_null) and not is_primary_key,
                        primary_key=is_primary_key,
                        default_sql=default_sql,
                        auto_generated=is_integer_rowid or default_is_database_managed,
                        foreign_key=foreign_key_by_column.get(column_name),
                    )
                )
            tables.append(Table(table_name, table_sql, tuple(columns)))
        return tables
    finally:
        connection.close()


def _parse_import_path(value: str, argument_name: str) -> tuple[str, str]:
    module, separator, name = value.rpartition(".")
    if (
            not separator
            or not module
            or not all(part.isidentifier() for part in module.split("."))
            or not name.isidentifier()
    ):
        raise ValueError(f"{argument_name} must be a dotted Python path, got {value!r}")
    return module, name


def _python_type(declared_type: str, overrides: Mapping[str, str]) -> str:
    normalized_type = _normalized_sql_type(declared_type)
    if normalized_type in overrides:
        return overrides[normalized_type]
    if normalized_type in ("BOOL", "BOOLEAN"):
        return "bool"
    if "INT" in normalized_type:
        return "int"
    if "CHAR" in normalized_type or "CLOB" in normalized_type or "TEXT" in normalized_type:
        return "str"
    if "BLOB" in normalized_type or not normalized_type:
        return "bytes"
    if "REAL" in normalized_type or "FLOA" in normalized_type or "DOUB" in normalized_type:
        return "float"
    if normalized_type == "DATE":
        return "datetime.date"
    if normalized_type in ("DATETIME", "TIMESTAMP"):
        return "datetime.datetime"
    if normalized_type == "TIME":
        return "datetime.time"
    return "Any"


def _unique_identifier(candidate: str, existing: set[str]) -> str:
    name = _python_identifier(candidate)
    if name not in existing:
        return name
    suffix = 2
    while f"{name}_{suffix}" in existing:
        suffix += 1
    return f"{name}_{suffix}"


def _entity_fields(table: Table) -> list[EntityField]:
    grouped: dict[int, list[Column]] = {}
    for column in table.columns:
        if column.foreign_key and len(column.foreign_key.columns) > 1:
            grouped.setdefault(column.foreign_key.identifier, []).append(column)

    fields: list[EntityField] = []
    seen_foreign_keys: set[int] = set()
    used_names: set[str] = set()
    for column in table.columns:
        foreign_key = column.foreign_key
        if foreign_key and foreign_key.identifier in grouped:
            if foreign_key.identifier in seen_foreign_keys:
                continue
            seen_foreign_keys.add(foreign_key.identifier)
            name = _unique_identifier(foreign_key.table, used_names)
            used_names.add(name)
            fields.append(EntityField(name, tuple(grouped[foreign_key.identifier]), foreign_key.table))
            continue

        name = _unique_identifier(column.name, used_names)
        used_names.add(name)
        fields.append(EntityField(name, (column,), foreign_key.table if foreign_key else None))
    return fields


def _reference_path(
        table_name: str,
        reference_module_prefix: str | None,
        reference_class_suffix: str,
        reference_map: Mapping[str, str | None],
) -> str | None:
    if table_name in reference_map:
        return reference_map[table_name]
    if reference_module_prefix is None:
        raise ValueError(
            f"Table {table_name!r} is referenced by a foreign key; configure "
            "--reference-module-prefix or a --reference-map entry"
        )
    module = reference_module_prefix.rstrip(".")
    return f"{module}.{_class_name(table_name)}{reference_class_suffix}"


def _format_type_import(type_name: str) -> tuple[str, str] | None:
    if type_name in _BUILTIN_TYPES or type_name.startswith("datetime."):
        return None
    return _parse_import_path(type_name, "type mapping")


def _type_annotation(
        declared_type: str, overrides: Mapping[str, str]
) -> tuple[str, tuple[str, str] | None]:
    type_name = _python_type(declared_type, overrides)
    if type_name.startswith("datetime.") or type_name in _BUILTIN_TYPES:
        return type_name, None
    import_path = _format_type_import(type_name)
    if import_path is None:
        return type_name, None
    return import_path[1], import_path


def _render_table(
        table: Table,
        descriptor_module: str,
        reference_module_prefix: str | None,
        reference_class_suffix: str,
        reference_map: Mapping[str, str | None],
        type_overrides: Mapping[str, str],
) -> str:
    class_name = _class_name(table.name) + "Data"
    fields = _entity_fields(table)
    imports: set[tuple[str, str]] = set()
    foreign_type_imports: set[tuple[str, str]] = set()
    needs_datetime = False
    needs_lazy_reference = False

    for field in fields:
        if field.reference_table is not None:
            reference = _reference_path(
                field.reference_table,
                reference_module_prefix,
                reference_class_suffix,
                reference_map,
            )
            if reference is not None:
                _parse_import_path(reference, "reference target")
                if any(
                        column.foreign_key and not column.foreign_key.references_primary_key
                        for column in field.columns
                ):
                    raise ValueError(
                        f"Foreign key from {table.name}.{field.name} references a non-primary key in "
                        f"{field.reference_table}; disable that DB reference with "
                        f"--reference-map {field.reference_table}=none"
                    )
            elif len(field.columns) > 1:
                raise ValueError(
                    f"Cannot disable the DB reference for composite foreign key "
                    f"{table.name}.{field.name}"
                )
            if reference is not None:
                foreign_type_imports.add((_class_name(field.reference_table) + "Data", field.reference_table))
                needs_lazy_reference = True
            else:
                for column in field.columns:
                    type_name, import_path = _type_annotation(column.declared_type, type_overrides)
                    if type_name.startswith("datetime."):
                        needs_datetime = True
                    if import_path:
                        imports.add(import_path)
        else:
            for column in field.columns:
                type_name, import_path = _type_annotation(column.declared_type, type_overrides)
                if type_name.startswith("datetime."):
                    needs_datetime = True
                if import_path:
                    imports.add(import_path)

    # Keep imports deterministic and avoid type-name collisions from overrides.
    imported_names: dict[str, str] = {}
    for module, name in imports:
        if name in imported_names and imported_names[name] != module:
            raise ValueError(f"Conflicting type imports for {name}: {module} and {imported_names[name]}")
        imported_names[name] = module

    lines = [
        "from __future__ import annotations",
        "",
        "from typing import TYPE_CHECKING, Any",
    ]
    if needs_datetime:
        lines.append("import datetime")
    lines.extend(["", "from pdxorm import BaseData, DBColumn"])
    if needs_lazy_reference:
        lines.append("from pdxorm.LazyReference import LazyReference")
    descriptor_module_path, _ = _parse_import_path(
        f"{descriptor_module}.Descriptor", "descriptor module"
    )
    lines.append(f"from {descriptor_module_path} import Descriptor")
    for module, name in sorted(imports):
        lines.append(f"from {module} import {name}")

    if foreign_type_imports:
        lines.extend(["", "if TYPE_CHECKING:"])
        for type_name, target_table in sorted(foreign_type_imports):
            target_class = _class_name(target_table) + "Data"
            if target_class != class_name:
                lines.append(f"    from .{target_class} import {target_class}")
    primary_key = [field for field in fields if any(f for f in field.columns if f.primary_key)]
    pk_types = [_type_annotation(field.columns[0].declared_type, type_overrides) for field in primary_key]
    lines.extend(["", "", f"class {class_name}(BaseData[tuple[{', '.join(p[0] for p in pk_types)}]]):"])
    if not fields:
        lines.append("    pass")
    for field in fields:
        label = ", ".join(column.name for column in field.columns)
        lines.append(f"    INFO_{field.name.upper()} = Descriptor({field.name!r}, {label!r})")
        reference = (
            _reference_path(
                field.reference_table,
                reference_module_prefix,
                reference_class_suffix,
                reference_map,
            )
            if field.reference_table
            else None
        )
        if reference:
            annotation = _class_name(field.reference_table) + "Data"
        else:
            annotation, _ = _type_annotation(field.columns[0].declared_type, type_overrides)
        if any(column.nullable or column.auto_generated for column in field.columns):
            annotation += " | None"

        rendered_columns = []
        for column in field.columns:
            default_value, default_is_database_managed = _parse_sqlite_literal(column.default_sql)
            arguments = [
                repr(field.name),
                repr(column.name),
                repr(column.nullable),
                f"LazyReference({reference!r})" if reference else "None",
            ]
            arguments.append(f"primary_key={column.primary_key!r}")
            if column.default_sql is not None:
                arguments.append(f"default_value={default_value!r}")
            arguments.append(
                f"auto_generated={column.auto_generated or default_is_database_managed!r}"
            )
            rendered_columns.append(f"DBColumn({', '.join(arguments)})")
        if len(rendered_columns) == 1:
            value = rendered_columns[0]
        else:
            value = "[\n" + "\n".join(f"        {column}," for column in rendered_columns) + "\n    ]"
        lines.append(f"    {field.name}: {annotation} = {value}")

    return "\n".join(lines) + "\n"


def generate_entities(
        database_path: str | Path,
        output_directory: str | Path,
        *,
        descriptor_module: str = "validation.Descriptor",
        reference_module_prefix: str | None = None,
        reference_class_suffix: str = "DB",
        reference_map: Mapping[str, str | None] | None = None,
        type_overrides: Mapping[str, str] | None = None,
        exclude_tables: Sequence[str] = (),
) -> list[Path]:
    """Generate one entity module per SQLite table and return the written paths."""
    database = Path(database_path)
    output = Path(output_directory)
    _parse_import_path(f"{descriptor_module}.Descriptor", "descriptor module")
    references = dict(reference_map or {})
    for table_name, reference in references.items():
        if not table_name:
            raise ValueError("Reference map table names cannot be empty")
        if reference is not None:
            _parse_import_path(reference, f"reference map for {table_name}")
    if reference_module_prefix is not None and not all(
            part.isidentifier() for part in reference_module_prefix.rstrip(".").split(".")
    ):
        raise ValueError(f"Invalid reference module prefix: {reference_module_prefix!r}")
    overrides = {
        _normalized_sql_type(sql_type): python_type for sql_type, python_type in (type_overrides or {}).items()
    }
    for declared_type, python_type in overrides.items():
        if python_type not in _BUILTIN_TYPES and not python_type.startswith("datetime."):
            _parse_import_path(python_type, f"type mapping for {declared_type}")

    tables = [table for table in _read_tables(database) if table.name not in set(exclude_tables)]
    generated_names: dict[str, str] = {}
    rendered = []
    for table in tables:
        module_name = _class_name(table.name) + "Data"
        if module_name in generated_names:
            raise ValueError(
                f"Tables {generated_names[module_name]!r} and {table.name!r} map to the same entity name"
            )
        generated_names[module_name] = table.name
        rendered.append(
            (
                output / f"{module_name}.py",
                _render_table(
                    table,
                    descriptor_module,
                    reference_module_prefix,
                    reference_class_suffix,
                    references,
                    overrides,
                ),
            )
        )

    output.mkdir(parents=True, exist_ok=True)
    generated_paths = []
    for path, source in rendered:
        path.write_text(source, encoding="utf-8")
        generated_paths.append(path)
    return generated_paths


def _parse_mapping(
        values: Sequence[str], argument_name: str, *, allow_none: bool = False
) -> dict[str, str | None]:
    mapping = {}
    for value in values:
        key, separator, target = value.partition("=")
        if not separator or not key or not target:
            raise ValueError(f"{argument_name} entries must use KEY=VALUE format: {value!r}")
        if key in mapping:
            raise ValueError(f"Duplicate {argument_name} entry for {key!r}")
        mapping[key] = None if allow_none and target.lower() == "none" else target
    return mapping


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Generate pdxorm BaseData entities from a SQLite database.")
    parser.add_argument("--database", type=Path, required=True, help="Path to the SQLite database file.")
    parser.add_argument("--output", type=Path, required=True, help="Directory for generated entity modules.")
    parser.add_argument(
        "--descriptor-module",
        default="validation.Descriptor",
        help="Module that exports Descriptor (default: validation.Descriptor).",
    )
    parser.add_argument(
        "--reference-module-prefix",
        help="Module prefix for inferred DB classes, such as db.models.",
    )
    parser.add_argument(
        "--reference-class-suffix",
        default="DB",
        help="Suffix for inferred DB class names (default: DB).",
    )
    parser.add_argument(
        "--reference-map",
        action="append",
        default=[],
        metavar="TABLE=module.Class",
        help="Explicit DB class path for a referenced table (or none); may be repeated.",
    )
    parser.add_argument(
        "--type-map",
        action="append",
        default=[],
        metavar="SQL_TYPE=module.Type",
        help="Python type override for a declared SQLite type; may be repeated.",
    )
    parser.add_argument(
        "--exclude-table",
        action="append",
        default=[],
        help="Table to skip; may be repeated.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _argument_parser()
    arguments = parser.parse_args(argv)
    try:
        paths = generate_entities(
            arguments.database,
            arguments.output,
            descriptor_module=arguments.descriptor_module,
            reference_module_prefix=arguments.reference_module_prefix,
            reference_class_suffix=arguments.reference_class_suffix,
            reference_map=_parse_mapping(arguments.reference_map, "--reference-map", allow_none=True),
            type_overrides=_parse_mapping(arguments.type_map, "--type-map"),
            exclude_tables=arguments.exclude_table,
        )
    except (FileNotFoundError, OSError, sqlite3.Error, ValueError) as error:
        parser.error(str(error))
    print(f"Generated {len(paths)} entities in {arguments.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
