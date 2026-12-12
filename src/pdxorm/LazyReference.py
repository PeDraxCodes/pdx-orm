import importlib
from typing import Any


class LazyReference:
    """Truthy placeholder for DBColumn.reference that imports the target table
    class only when first used, breaking circular imports. @AI"""

    def __init__(self, path: str) -> None:
        self._path = path
        self._cls: type | None = None

    def _resolve(self) -> type:
        if self._cls is None:
            module_name, _, attr = self._path.rpartition(".")
            self._cls = getattr(importlib.import_module(module_name), attr)
        return self._cls

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._resolve()(*args, **kwargs)

    def __getattr__(self, item: str) -> Any:
        if item in ("_path", "_cls"):
            raise AttributeError(item)
        return getattr(self._resolve(), item)