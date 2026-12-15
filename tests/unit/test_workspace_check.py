"""Only objects created for this workspace check may be removed."""

import pytest

from tests.workspace.run import cleanup


@pytest.mark.parametrize("change", ["schema", "unexpected", "creator", "table", "renamed", None])
def test_cleanup_only_removes_the_original_test_objects(change):
    # An interruption can leave the recovery fixture under its temporary name.
    name = "orders_away" if change == "renamed" else "orders"
    remaining = {"lab.check", f"lab.check.{name}"}
    if change == "unexpected":
        remaining.add("lab.check.unrelated")
    original = remaining.copy()

    def cli(resource, action, name, *args):
        if action == "delete":
            remaining.remove(name)
        elif resource == "schemas":
            return {"schema_id": "replacement" if change == "schema" else "test-id"}
        elif action == "list":
            return [
                {
                    "name": table.split(".")[-1],
                    "full_name": table,
                    "table_id": "original",
                    "table_type": "MANAGED",
                    "created_by": "other" if change == "creator" else "sp",
                }
                for table in sorted(remaining)
                if table != "lab.check"
            ]
        else:
            return {"table_id": "replacement" if change == "table" else "original"}

    if change not in (None, "renamed"):
        with pytest.raises(RuntimeError, match=r"lab\.check"):
            cleanup(cli, "lab", "check", "test-id", "sp")
        assert remaining == original
    else:
        cleanup(cli, "lab", "check", "test-id", "sp")
        assert not remaining
