from dagster import Definitions, load_assets_from_modules, load_asset_checks_from_modules
from scripts import test_checks
from scripts import checks_calidad

# Cargar assets
assets = load_assets_from_modules([test_checks])

# Cargar checks
checks = load_asset_checks_from_modules([checks_calidad])

defs = Definitions(
    assets=assets,
    asset_checks=checks
)