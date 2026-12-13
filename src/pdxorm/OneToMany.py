from typing import TYPE_CHECKING, Type

from pdxorm.LazyReference import LazyReference

if TYPE_CHECKING:
    from pdxorm.AbstractTable import AbstractTable


class OneToMany:
    """Describes a virtual collection joined through columns in two tables."""

    def __init__(
            self,
            reference: Type["AbstractTable"] | LazyReference,
            local_column: str,
            referenced_column: str,
            *,
            init: bool = False,
    ) -> None:
        self.reference = reference
        self.local_column = local_column
        self.referenced_column = referenced_column
