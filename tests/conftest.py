from mini_lakehouse.dbt_project import prepare
from mini_lakehouse.settings import Settings

# Parse the dbt project before any test module imports the dbt assets, so tests never run
# against a stale manifest.json.
prepare(Settings.from_env())
