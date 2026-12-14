import pytest

from pdgworkflow import ConfigManager, StagedTo3DConverter, WorkflowManager


def test_defaults_are_valid_without_a_config_file():
    config = ConfigManager()

    assert config.get("tms_id") == "WGS1984Quad"
    assert WorkflowManager().config.get("dir_input") == "input"


def test_geotiff_tiling_flag_defaults_off_and_is_bool():
    assert ConfigManager().is_geotiff_tiling_enabled() is False
    assert (
        ConfigManager({"enable_geotiff_tiling": 1}).is_geotiff_tiling_enabled()
        is True
    )


def test_staging_options_come_straight_from_config():
    config = ConfigManager(
        {"tms_id": "WebMercatorQuad", "z_range": (2, 5), "input_crs": "EPSG:4326"}
    )

    assert config.get("tms_id") == "WebMercatorQuad"
    assert config.get_max_z() == 5
    assert list(config.get("tile_path_structure")) == ["style", "tms", "z", "x", "y"]
    assert config.get("input_crs") == "EPSG:4326"
    assert config.get("simplify_tolerance") == 0.0001


def test_raster_config_uses_existing_raster_configuration():
    raster = ConfigManager({"tile_size": (64, 32)}).get_raster_config()

    assert raster["shape"] == (64, 32)
    assert raster["centroid_properties"] == (
        "staging_centroid_x",
        "staging_centroid_y",
    )
    assert raster["stats"][0]["name"] == "polygon_count"


def test_3d_leaf_z_uses_existing_tiles_configuration():
    assert (
        StagedTo3DConverter(
            ConfigManager({"z_coord": 12, "geometricError": 3, "version": "v1"})
        ).get_3dtiles_z_coord()
        == 12
    )
    assert (
        StagedTo3DConverter(ConfigManager({"z_coord": 0})).get_3dtiles_z_coord()
        == ConfigManager({}).get_max_z()
    )


@pytest.mark.parametrize(
    "val_range, z_range, data_range, expected",
    [
        # configured ends are kept; unset ends come from the data
        ([None, 100], None, (5, 500), (5, 100)),
        ([0, None], None, (-5, 50), (0, 50)),
        ([None, None], None, (5, 500), (5, 500)),
        ([1, 2], None, (5, 500), (1, 2)),
        # a z level's ends win over the general ones, end by end
        ([None, 100], [10, None], (5, 500), (10, 100)),
        ([0, 100], [None, 50], None, (0, 50)),
    ],
)
def test_resolve_value_range(val_range, z_range, data_range, expected):
    stat = {"name": "v", "val_range": val_range}
    if z_range is not None:
        stat["z_config"] = {"0": {"val_range": z_range}}
    config = ConfigManager({"statistics": [stat]})

    assert config.resolve_value_range("v", 0, data_range) == expected
    # nothing is written to the config
    assert config.get_value_range("v") == val_range


@pytest.mark.parametrize(
    "stat, data_range",
    [
        # the data is all below the configured min
        ({"val_range": [-20, None]}, (-30, -25)),
        # a z level's min and the general max don't fit together
        ({"val_range": [None, 10], "z_config": {"0": {"val_range": [50, None]}}}, None),
        # an unset end and no data range
        ({"val_range": [None, 100]}, None),
        ({"val_range": [None, None]}, (None, None)),
    ],
)
def test_resolve_value_range_raises_without_a_usable_range(stat, data_range):
    config = ConfigManager({"statistics": [{"name": "v", **stat}]})

    with pytest.raises(ValueError):
        config.resolve_value_range("v", 0, data_range)


def test_geotiff_tiling_turns_off_vector_steps():
    from pdgworkflow.ConfigManager import ConfigManager

    vector = ConfigManager({})
    assert vector.is_stager_enabled()
    assert vector.is_raster_enabled()
    assert vector.is_3dtiles_enabled()

    geotiff = ConfigManager(
        {
            "enable_geotiff_tiling": True,
            "enable_stager": True,
            "enable_raster": True,
            "enable_3dtiles": True,
        }
    )
    assert not geotiff.is_stager_enabled()
    assert not geotiff.is_raster_enabled()
    assert not geotiff.is_3dtiles_enabled()
