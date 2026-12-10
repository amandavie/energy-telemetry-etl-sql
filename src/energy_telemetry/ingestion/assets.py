"""Reference master catalog of simulated Norwegian / North Sea energy assets."""

from __future__ import annotations

from energy_telemetry.domain.models import AssetMetadata, AssetType

DEFAULT_ASSET_CATALOG: tuple[AssetMetadata, ...] = (
    AssetMetadata(
        asset_id="NO-STV-WIND-01",
        asset_name="Utsira Nord Offshore Wind Array",
        asset_type=AssetType.OFFSHORE_WIND,
        region="NO2_NORTH_SEA",
        rated_capacity_mw=120.0,
        operator_name="Nordic Offshore Wind AS",
        commissioning_year=2024,
    ),
    AssetMetadata(
        asset_id="NO-ROG-HYDRO-01",
        asset_name="Lysebotn Pumped Hydro Station",
        asset_type=AssetType.HYDRO,
        region="NO2_ROGALAND",
        rated_capacity_mw=210.0,
        operator_name="Rogaland Kraftproduksjon AS",
        commissioning_year=2018,
    ),
    AssetMetadata(
        asset_id="NO-STV-SOLAR-01",
        asset_name="Jaeren Utility Solar Park",
        asset_type=AssetType.SOLAR,
        region="NO2_ROGALAND",
        rated_capacity_mw=35.0,
        operator_name="VestSol Energi AS",
        commissioning_year=2023,
    ),
    AssetMetadata(
        asset_id="NO-KRM-LOAD-01",
        asset_name="Karmoy Industrial Smelter Substation",
        asset_type=AssetType.INDUSTRIAL_LOAD,
        region="NO2_ROGALAND",
        rated_capacity_mw=150.0,
        operator_name="Fjord Metallurgi ASA",
        commissioning_year=2015,
    ),
    AssetMetadata(
        asset_id="NO-STV-BESS-01",
        asset_name="Risavika Grid-Scale Battery Storage",
        asset_type=AssetType.BATTERY_STORAGE,
        region="NO2_ROGALAND",
        rated_capacity_mw=50.0,
        operator_name="Stavanger Nettbalanse AS",
        commissioning_year=2025,
    ),
)


def get_asset_catalog_map(
    catalog: tuple[AssetMetadata, ...] = DEFAULT_ASSET_CATALOG,
) -> dict[str, AssetMetadata]:
    """Index asset metadata by `asset_id` for O(1) lookup during DQ and transform."""
    return {asset.asset_id: asset for asset in catalog}
