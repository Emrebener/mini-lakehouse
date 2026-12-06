"""Lakekeeper's two HTTP APIs: the Iceberg REST catalog and the management API.

Both are unauthenticated here, on the host of `Settings.catalog_uri`: the catalog under
`/catalog/v1`, the management API under `/management/v1`. A catalog call goes under the
warehouse's prefix, which the catalog's config endpoint gives for the warehouse's name. No call
sends a storage key. Loading a table makes the catalog vend storage credentials with the
response; these helpers keep only the location from it.
"""

import json
import time
import urllib.error
import urllib.parse
import urllib.request

from mini_lakehouse.settings import Settings

TIMEOUT_SECONDS = 30
# The error type in Lakekeeper's answer when a warehouse cannot be deleted yet.
UNFINISHED_TASKS = "WarehouseHasUnfinishedTasks"


class CatalogError(RuntimeError):
    """Lakekeeper answered with an HTTP error; `status` and `body` are its code and text."""

    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


def _call(url: str, method: str = "GET", body: dict | None = None) -> dict | None:
    """One request; the parsed JSON body, or None if empty. CatalogError on an HTTP error."""
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            payload = response.read()
    except urllib.error.HTTPError as err:
        raise CatalogError(err.code, err.read().decode(errors="replace")) from None
    return json.loads(payload) if payload else None


def _quote(name: str) -> str:
    return urllib.parse.quote(name, safe="")


def management(
    path: str, method: str = "GET", body: dict | None = None, *, settings: Settings | None = None
) -> dict | None:
    """Call Lakekeeper's management API, e.g. `management("/management/v1/warehouse")`."""
    parts = urllib.parse.urlsplit((settings or Settings.from_env()).catalog_uri)
    return _call(f"{parts.scheme}://{parts.netloc}{path}", method, body)


def warehouse_id(name: str) -> str:
    for warehouse in management("/management/v1/warehouse")["warehouses"]:
        if warehouse["name"] == name:
            return warehouse.get("id") or warehouse["warehouse-id"]
    raise LookupError(f"no warehouse named {name}")


def delete_warehouse(name: str, *, timeout: float = 120.0) -> None:
    """Delete the warehouse `name`, which must hold no namespace.

    Lakekeeper refuses while a purge of its tables is unfinished (409,
    WarehouseHasUnfinishedTasks), so this asks again each second until `timeout`, then raises.
    """
    path = f"/management/v1/warehouse/{warehouse_id(name)}"
    deadline = time.monotonic() + timeout
    while True:
        try:
            management(path, "DELETE")
            return
        except CatalogError as err:
            if UNFINISHED_TASKS not in err.body or time.monotonic() >= deadline:
                raise
        time.sleep(1.0)


def warehouse_prefixes() -> dict[str, str]:
    """Each warehouse's name and its key prefix in the bucket."""
    return {
        warehouse["name"]: warehouse["storage-profile"]["key-prefix"]
        for warehouse in management("/management/v1/warehouse")["warehouses"]
    }


def prefix(settings: Settings) -> str:
    """The catalog's path prefix for `settings.warehouse` (the warehouse's ID in Lakekeeper).

    Not cached: a warehouse deleted and created again under the same name gets a new one.
    """
    query = urllib.parse.urlencode({"warehouse": settings.warehouse})
    config = _call(f"{settings.catalog_uri}/v1/config?{query}")
    return {**config["defaults"], **config["overrides"]}["prefix"]


def rest(
    settings: Settings, path: str, method: str = "GET", body: dict | None = None
) -> dict | None:
    """Call the catalog under `/catalog/v1/<prefix of settings.warehouse>`; `path` starts with /."""
    return _call(f"{settings.catalog_uri}/v1/{prefix(settings)}{path}", method, body)


def _pages(settings: Settings, path: str, key: str) -> list:
    """Every item of a listing: the catalog returns pages and a `next-page-token`."""
    items, token = [], None
    separator = "&" if "?" in path else "?"
    while True:
        page = rest(settings, path + (f"{separator}pageToken={_quote(token)}" if token else ""))
        items += page[key]
        token = page.get("next-page-token")
        if not token or not page[key]:
            return items


def namespaces(settings: Settings) -> list[str]:
    """The warehouse's namespaces. Only top-level ones: DuckDB and dbt create no others."""
    return [levels[0] for levels in _pages(settings, "/namespaces", "namespaces")]


def child_namespaces(settings: Settings, namespace: str) -> list[list[str]]:
    """The namespaces directly under the top-level `namespace`, each as its list of levels.

    `namespaces` lists only the top level; these are the ones it leaves out.
    """
    return _pages(settings, f"/namespaces?parent={_quote(namespace)}", "namespaces")


def _identifiers(settings: Settings, kind: str) -> list[tuple[str, str]]:
    return [
        (namespace, identifier["name"])
        for namespace in namespaces(settings)
        for identifier in _pages(settings, f"/namespaces/{_quote(namespace)}/{kind}", "identifiers")
    ]


def tables(settings: Settings) -> list[tuple[str, str]]:
    """Every table of the warehouse, as (namespace, name)."""
    return _identifiers(settings, "tables")


def views(settings: Settings) -> list[tuple[str, str]]:
    """Every view of the warehouse, as (namespace, name)."""
    return _identifiers(settings, "views")


def table_location(settings: Settings, namespace: str, table: str) -> str:
    """The table's folder, as `s3://...`: the location in its metadata."""
    loaded = rest(settings, f"/namespaces/{_quote(namespace)}/tables/{_quote(table)}")
    return loaded["metadata"]["location"]


def view_location(settings: Settings, namespace: str, view: str) -> str:
    """The view's folder, as `s3://...`: the location in its metadata. A view has a folder of
    its own, with its metadata files."""
    loaded = rest(settings, f"/namespaces/{_quote(namespace)}/views/{_quote(view)}")
    return loaded["metadata"]["location"]


def drop_table(settings: Settings, namespace: str, table: str, *, purge: bool) -> None:
    """Drop a table; with `purge`, Lakekeeper then deletes its folder, in a task of its own.

    Without it the folder stays, as after DuckDB's DROP TABLE. The flag is always sent, since
    Lakekeeper also purges when a request carries none.
    """
    rest(
        settings,
        f"/namespaces/{_quote(namespace)}/tables/{_quote(table)}"
        f"?purgeRequested={'true' if purge else 'false'}",
        "DELETE",
    )


def drop_view(settings: Settings, namespace: str, view: str) -> None:
    rest(settings, f"/namespaces/{_quote(namespace)}/views/{_quote(view)}", "DELETE")


def create_namespace(settings: Settings, namespace: str) -> None:
    """Create a top-level namespace."""
    rest(settings, "/namespaces", "POST", {"namespace": [namespace]})


def drop_namespace(settings: Settings, namespace: str) -> None:
    """Drop an empty namespace."""
    rest(settings, f"/namespaces/{_quote(namespace)}", "DELETE")


def register_table(settings: Settings, namespace: str, name: str, metadata_location: str) -> None:
    """Make a table `namespace.name` from an existing metadata file (`s3://...metadata.json`)."""
    rest(
        settings,
        f"/namespaces/{_quote(namespace)}/register",
        "POST",
        {"name": name, "metadata-location": metadata_location},
    )
