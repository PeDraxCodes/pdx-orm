from dataclasses import dataclass
from typing import dataclass_transform

from pdxorm.DBColumn import DBColumn
from pdxorm.OneToMany import OneToMany


@dataclass
class MetaInformation:
    fields: dict[str, DBColumn | list[DBColumn]]  # Dict from {model_attr: Field_instance}
    db_columns: dict[str, DBColumn]  # Map from {db_column_name: Field_instance}
    primary_keys: list[DBColumn]  # List of primary key fields
    foreign_keys: dict[str, list[DBColumn]]  # Map from {model_attr: [Field_instance]}
    one_to_many_fields: dict[str, DBColumn]  # Map from {model_attr: Field_instance}
    virtual_relations: dict[str, OneToMany]
    auto_generated_fields: list[DBColumn]  # List of auto generated fields

    fields_without_lists: dict[str, DBColumn] = None  # noqa

    def __post_init__(self):
        self.fields_without_lists = {key: item[0] if isinstance(item, list) else item for key, item in self.fields.items()}


@dataclass_transform(kw_only_default=True, field_specifiers=(DBColumn, OneToMany))
class ModelMeta(type):
    def __new__(mcs, name, bases, cls_dict):  # noqa: ANN001

        # skip Meta class for the base model
        if name == 'BaseModel':
            return super().__new__(mcs, name, bases, cls_dict)

        fields: dict[str, DBColumn | list[DBColumn]] = {}
        db_columns: dict[str, DBColumn] = {}
        primary_key_field: list[DBColumn] = []
        foreign_key_field: dict[str, list[DBColumn]] = {}
        one_to_many_field: dict[str, DBColumn] = {}
        virtual_relations: dict[str, OneToMany] = {}
        auto_generated_field: list[DBColumn] = []

        # delete the passed class attributes values
        for key, value in list(cls_dict.items()):
            if isinstance(value, DBColumn):
                value.model_attribute = key  # tell the field which attribute it belongs to
                if value.field_name is None:  # default db name
                    value.field_name = key
                fields[key] = value  # save the field in the dict
                db_columns[value.db_field_name] = value  # save the field in the db_columns dict
                if value.primary_key:
                    primary_key_field.append(value)
                if value.auto_generated:
                    auto_generated_field.append(value.field_name)

                if value.reference:
                    if value.referenced_column:
                        one_to_many_field[key] = value
                    else:
                        foreign_key_field[key] = [value]

                del cls_dict[key]
            elif isinstance(value, OneToMany):
                virtual_relations[key] = value
                del cls_dict[key]
            elif isinstance(value, list):
                # check if the list contains DBColumn instances
                if all(isinstance(item, DBColumn) for item in value):
                    for item in value:
                        db_columns[item.db_field_name] = item
                        if item.primary_key:
                            primary_key_field.append(item)
                    foreign_key_field[key] = value
                    fields[key] = value

        # save the collected data in the meta dict
        meta = {
            'fields': fields,  # Dict from {model_attr: Field_instance}
            'primary_keys': primary_key_field,  # List of primary key fields
            'db_columns': db_columns,  # Map from {db_column_name: Field_instance}
            'auto_generated_fields': auto_generated_field,
            'foreign_keys': foreign_key_field,  # Map from {model_attr: [Field_instance]}
            'one_to_many_fields': one_to_many_field,  # Map from {model_attr: [Field_instance]}
            'virtual_relations': virtual_relations,
        }

        if "__orig_bases__" in cls_dict and cls_dict["__orig_bases__"] and cls_dict["__orig_bases__"][
            0].__name__ != "BaseData" and \
                cls_dict["__orig_bases__"][0].__name__ != "Generic":
            meta["fields"].update(cls_dict["__orig_bases__"][0].meta().fields)
            meta["db_columns"].update(cls_dict["__orig_bases__"][0].meta().db_columns)
            meta["primary_keys"].extend(cls_dict["__orig_bases__"][0].meta().primary_keys)
            meta["foreign_keys"].update(cls_dict["__orig_bases__"][0].meta().foreign_keys)
            meta["one_to_many_fields"].update(cls_dict["__orig_bases__"][0].meta().one_to_many_fields)
            meta["virtual_relations"].update(cls_dict["__orig_bases__"][0].meta().virtual_relations)
            meta["auto_generated_fields"].extend(cls_dict["__orig_bases__"][0].meta().auto_generated_fields)

        meta = MetaInformation(**meta)
        cls_dict['_meta'] = meta  # save the meta dict in the class dict

        # create the new class
        new_class = super().__new__(mcs, name, bases, cls_dict)

        return new_class
