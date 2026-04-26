import json
import typing
from typing import Any, dataclass_transform

from .DBColumn import DBColumn
from .ModelMeta import MetaInformation, ModelMeta
from .OneToMany import OneToMany
from .utils import get_as_tuple, get_elements_as_list


class LazyField:
    def __init__(self, db_values: list[Any], reference: Any):
        self.db_values = db_values
        self.reference = reference

    def __get__(self, instance, owner):
        raise AttributeError("This field is not loaded yet. Please load it from the database first.")


@dataclass_transform(kw_only_default=True, field_specifiers=(DBColumn, OneToMany))
class BaseData[K: tuple](metaclass=ModelMeta):
    def __init__(self, **kwargs):
        self._meta: MetaInformation = self.__class__._meta  # Zugriff auf die Metadaten der Klasse
        self._data = kwargs.get("date_from_db_raw", None)  # Raw-Data from db if given
        self._loaded_from_db = False  # Flag, ob das Objekt aus der DB kommt
        self._lazy_fields = {}

        for field_name, field_obj in self._meta.fields_without_lists.items():
            # Setze Standardwerte oder übergebene Werte
            if isinstance(field_obj, list):
                default_value = None
            else:
                default_value = field_obj.default_value
            value = kwargs.get(field_name, default_value)
            if isinstance(value, dict):
                # Wenn der Wert ein Dictionary ist, konvertiere ihn in das richtige Format
                value = field_obj.reference.dataclass(**value)
            if isinstance(value, list):
                # Wenn der Wert eine Liste ist, konvertiere ihn in die richtige Form
                value = [field_obj.reference.dataclass(**item) if isinstance(item, dict) else item for item in value]

            if value is not None and not isinstance(value,
                                                    LazyField) and field_obj.reference and not self._is_type_or_list_type(
                value, BaseData):
                value = LazyField(value, field_obj.reference)
                self._lazy_fields[field_name] = value
                continue  # don't set the value yet, because it is lazy loaded
            self.__dict__[field_name] = value
        for field_name, relation in self._meta.virtual_relations.items():
            value = kwargs.get(field_name)
            if isinstance(value, list):
                value = [
                    relation.reference.dataclass(**item) if isinstance(item, dict) else item
                    for item in value
                ]
            self.__dict__[field_name] = value

        # self.validate_types()

    def __repr__(self):
        field_values = ', '.join(f"{k.field_name}={getattr(self, k.field_name)}" for k in self._meta.primary_keys)
        return f"{self.__class__.__name__}(Pk[{field_values}])"

    def __str__(self):
        pks = get_elements_as_list(self._meta.primary_keys, lambda x: x.field_name)
        pk_values = ', '.join(f"{k.field_name}={self.__dict__[k.field_name]}" for k in self._meta.primary_keys)

        field_values = ', '.join(
            f"{k}={self.get_db_value(k)}" for k in self._meta.fields.keys() if k not in pks)

        return f"{self.__class__.__name__}(Pk[{pk_values}], {field_values})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, self.__class__):
            return False
        if self.pk != other.pk:
            return False
        for field_name in self._meta.fields.keys():
            if self.get_db_value(field_name) != other.get_db_value(field_name):
                return False
        return True

    def __hash__(self):
        return hash((self.__class__, self.pk))

    def __getattr__(self, name: str) -> Any:
        # This only runs if 'name' wasn't found in self.__dict__
        if name in self._lazy_fields:
            raise AttributeError(f"The field '{name}' is not loaded yet. Please load it from the database first.")

        raise AttributeError(f"'{self.__class__.__name__}' object has no attribute '{name}'")

    @classmethod
    def from_db_dict(cls, db_dict: dict) -> "BaseData":
        """
        Converts a dictionary from the database to an instance of the class.
        No dict nesting allowed only other instances of BaseData
        """
        obj = cls.__new__(cls)
        obj._loaded_from_db = True
        obj._lazy_fields = {}
        for field_name, field_obj in cls.meta().fields_without_lists.items():
            value = db_dict.get(field_obj.db_field_name, field_obj.default_value)
            reference = field_obj.reference

            if reference and value is not None:
                if isinstance(value, BaseData):
                    obj.__dict__[field_name] = value.copy()  # make copy because AbstractTable can often bulk-loads references
                elif isinstance(value, list):
                    if len(value) == 0:
                        obj.__dict__[field_name] = []
                    elif isinstance(value[0], BaseData):  # expect the list to have the same type
                        obj.__dict__[field_name] = [item.copy() for item in value]
                    else:
                        obj.__dict__[field_name] = [reference.dataclass.from_db_dict(item) for item in value]
                elif isinstance(value, dict):
                    obj.__dict__[field_obj.field_name] = reference.dataclass.from_db_dict(value)
                else:
                    collect_lazy_values = []
                    for field in get_elements_as_list(cls.meta().fields[field_name]):
                        collect_lazy_values.append(db_dict[field.db_field_name])
                    obj.__dict__["_lazy_fields"][field_obj.field_name] = LazyField(collect_lazy_values, reference)
            else:
                obj.__dict__[field_name] = value
        for field_name in cls.meta().virtual_relations:
            if field_name in db_dict:
                obj.__dict__[field_name] = db_dict[field_name]
        return obj

    @staticmethod
    def _is_type_or_list_type(value: Any, expected_type: Any) -> bool:
        """
        Check if the value is of the expected type or a list of the expected type.
        """
        if isinstance(value, list):
            return isinstance(value[0], expected_type) if len(value) > 0 else True  # expect the list to have the same type
        return isinstance(value, expected_type)

    def validate_types(self):
        """
        Validates the types of the attributes of the object. (AI)
        """
        for name, expected_type in self.__annotations__.items():
            origin = typing.get_origin(expected_type)
            args = typing.get_args(expected_type)
            value = self.__dict__[name]
            if isinstance(value, LazyField):
                continue
            if value is None:
                continue

            if origin is typing.Union and type(None) in args:  # Optional types
                non_none_args = tuple(arg for arg in args if arg is not type(None))
                isvalid = isinstance(value, non_none_args) or value is None
            elif origin is typing.Literal:  # Literal types
                isvalid = value in args
            elif origin:  # Other generic types
                isvalid = isinstance(value, origin)
            else:  # Simple types
                isvalid_boolean_int = expected_type is bool and isinstance(value, int) and value in (0, 1)
                isvalid = isinstance(value, expected_type) or isvalid_boolean_int

            if not isvalid:
                raise TypeError(f"Type of {name} is not {expected_type}, but {type(value)}: {value}")

    @property
    def primary_key(self) -> tuple:
        """
        Returns the primary key of the object.
        """
        return tuple(self.__dict__[field.field_name] for field in self._meta.primary_keys)

    @property
    def pk(self) -> K:
        """
        Returns the primary key of the object as a database representation.
        """
        key = []

        for field in self._meta.primary_keys:
            key.extend(self.get_db_value(field.field_name))
        return tuple(key)

    @classmethod
    def meta(cls) -> MetaInformation:
        """
        Returns the meta information of the object.
        """
        return cls._meta

    def get_as_db_name(self, db_colum: str) -> Any:
        """
        Arguments:
            db_colum: The database column name to get the value for.
        Returns the value of the object as a database name.
        """
        if db_colum not in self._meta.db_columns:
            raise ValueError(f"Column {db_colum} not found in meta information")
        return self.__dict__[self._meta.db_columns[db_colum].field_name]

    def get_db_value(self, attribute: str) -> tuple[Any, ...]:
        """
        Arguments:
            attribute: The attribute name to get the value for.
        Returns the value of the object as a database value.
        """
        if attribute not in self._meta.fields:
            raise ValueError(f"Column {attribute} not found in meta information")
        value = self.__dict__[attribute]
        if value is None:
            return (None,) * len(get_as_tuple(self._meta.fields[attribute]))
        if isinstance(value, LazyField):
            return get_as_tuple(value.db_values)
        if isinstance(value, BaseData):
            return value.pk
        if isinstance(value, list):
            return None if len(value) == 0 else \
                (value[0].get_values_for_columns([self._meta.fields[attribute].referenced_column])[0],)
        return (value,)

    def set_db_value(self, attribute: str, value: Any) -> None:
        """
        Sets the value of the object for the given attribute.
        Args:
            attribute: The attribute name to set the value for.
            value: The value to set.
        """
        if attribute not in self._meta.fields:
            raise ValueError(f"Column {attribute} not found in meta information")
        if isinstance(value, LazyField):
            value = value.db_values
        if isinstance(value, BaseData) or self._meta.db_columns[attribute].reference:
            value = LazyField(value, self._meta.db_columns[attribute].reference)
        self.__dict__[attribute] = value

    def get_values_for_columns(self, columns: list[str] | set[str]) -> list[Any]:
        """
        Returns the values for the given columns.
        Args:
            columns: A list of database column names to get values for.
        """
        values: list[Any] = []
        already_seen: set[Any] = set()
        for col in columns:
            if col not in self._meta.db_columns:
                raise ValueError(f"Column {col} not found in meta information")
            attr_name = self.meta().db_columns[col].field_name
            if attr_name in already_seen:
                continue
            already_seen.add(attr_name)
            values.extend(self.get_db_value(attr_name))

        return values

    def as_json(self, indent: int = 2, default: Any = str) -> str:
        """
        Returns a JSON representation of the object.
        """
        return json.dumps(self.as_dict(), indent=indent, default=default)

    def as_dict(self) -> dict:
        """
        Returns a JSON representation of the object as a dictionary.
        """
        fields = (*self._meta.fields.keys(), *self._meta.virtual_relations.keys())
        return {k: self._dict_or_elem(getattr(self, k)) for k in fields}

    def _dict_or_elem(self, obj: Any):  # noqa: ANN202
        if isinstance(obj, list):
            return [self._dict_or_elem(x) for x in obj]
        elif isinstance(obj, BaseData):
            return obj.as_dict()
        elif isinstance(obj, dict):
            return {k: self._dict_or_elem(v) for k, v in obj.items()}
        else:
            return obj

    def copy(self) -> typing.Self:
        """
        Returns a copy of the object.
        """
        new_obj = self.__class__.__new__(self.__class__)
        new_obj.__dict__ = self.__dict__.copy()
        for key, value in new_obj.__dict__.items():
            if isinstance(value, BaseData):
                new_obj.__dict__[key] = value.copy()
            elif isinstance(value, list):
                new_obj.__dict__[key] = [v.copy() if isinstance(v, BaseData) else v for v in value]

        return new_obj
