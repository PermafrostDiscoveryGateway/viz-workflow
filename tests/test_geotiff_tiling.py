"""Workflow-level tests of GeoTIFF tiling (RasterTiler.tiles_from_geotiffs).

The per-tile operations it calls (tile_from_rasters, render_geotiff_tile,
etc.) are tested in viz-raster; these tests cover what the workflow adds:
config handling, tile selection, one color stretch across tiles, output
paths, logging, and recoloring.
"""

import json
import logging
from pathlib import Path

import morecantile
import numpy as np
import pytest
import rasterio
from PIL import Image
from rasterio.transform import from_bounds

from pdgraster import Palette
from pdgworkflow import RasterTiler, WorkflowManager

NODATA = -9999.0
GRAY = Palette(["#000000", "#ffffff"], "#ffffff00")


def write_tif(path, data, bounds, crs="EPSG:4326", nodata=NODATA):
    data = np.asarray(data, dtype="float32")
    if data.ndim == 2:
        data = data[np.newaxis]
    count, height, width = data.shape
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=height,
        width=width,
        count=count,
        dtype="float32",
        crs=crs,
        transform=from_bounds(*bounds, width, height),
        nodata=nodata,
    ) as dst:
        dst.write(data)
    return str(path)


def stat(name="v", val_range=(None, None), nodata_val=None):
    return {
        "name": name,
        "val_range": list(val_range),
        "palette": ["#000000", "#ffffff"],
        "nodata_val": nodata_val,
    }


def make_tiler(tmp_path, statistics, z_range, **config):
    return RasterTiler(
        {
            "dir_input": str(tmp_path / "in"),
            "ext_input": ".tif",
            "dir_web_tiles": str(tmp_path / "web_tiles"),
            "dir_geotiff": str(tmp_path / "geotiff"),
            "filename_rasterization_events": str(tmp_path / "events.csv"),
            "filename_rasters_summary": str(tmp_path / "summary.csv"),
            "z_range": z_range,
            "statistics": statistics,
            **config,
        }
    )


def web_path(tiler, tile, style="v"):
    return tiler.tiles.path_from_tile(tile, base_dir="web_tiles", style=style)


def rgba(path, row, col):
    return Image.open(path).convert("RGBA").getpixel((col, row))


def gray(value, lo, hi):
    """The color WebImage gives value with the GRAY palette and range."""
    return tuple(int(c) for c in GRAY.rgba_list[int((value - lo) * 255 / (hi - lo))])


def zxy(path):
    z, x, y = path.rsplit(".", 1)[0].split("/")[-3:]
    return int(z), int(x), int(y)


@pytest.mark.parametrize("tms_id", ["WGS1984Quad", "WebMercatorQuad"])
def test_writes_tiles_covering_inputs_with_path_manager(tmp_path, tms_id):
    write_tif(tmp_path / "in" / "a.tif", np.ones((16, 16)), (-150, 60, -140, 70))
    tiler = make_tiler(tmp_path, [stat(val_range=(0, 2))], (0, 3), tms_id=tms_id)
    tms = tiler.tiles.tms

    written = tiler.tiles_from_geotiffs()

    expected = {web_path(tiler, t) for t in tms.tiles(-150, 60, -140, 70, [0, 1, 2, 3])}
    assert set(written) == expected
    for p in written:
        assert Path(
            tiler.tiles.path_from_tile(zxy_tile(p), base_dir="geotiff")
        ).exists()


def zxy_tile(path):
    z, x, y = zxy(path)
    return morecantile.Tile(x, y, z)


def test_disjoint_inputs_leave_gap_empty(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((16, 16)), (-170, 0, -160, 10))
    write_tif(tmp_path / "in" / "b.tif", np.ones((16, 16)) * 2, (160, 0, 170, 10))
    tiler = make_tiler(tmp_path, [stat()], (0, 3))

    written = tiler.tiles_from_geotiffs()

    xs = {x for z, x, _ in map(zxy, written) if z == 3}
    # z3 tiles are 22.5 deg wide: only the outermost columns have data
    assert xs == {0, 15}


def test_colors_use_one_stretch_across_tiles(tmp_path):
    # Raster straddles the z1 tile boundary at lon -90. Left half spans
    # 0..50 and right half 50..100, so a per-tile stretch would render 50
    # differently on each side.
    data = np.full((16, 32), 50, dtype="float32")
    data[:, 0] = 0
    data[:, -1] = 100
    write_tif(tmp_path / "in" / "a.tif", data, (-100, 0, -80, 10))
    tiler = make_tiler(tmp_path, [stat()], (1, 1))

    tiler.tiles_from_geotiffs()

    colors = set()
    for x in (0, 1):
        tile = morecantile.Tile(x, 0, 1)
        with rasterio.open(tiler.tiles.path_from_tile(tile, base_dir="geotiff")) as src:
            values = src.read(1)
        img = np.asarray(Image.open(web_path(tiler, tile)).convert("RGBA"))
        colors |= {tuple(c) for c in img[values == 50]}
    assert colors == {gray(50, 0, 100)}


def test_configured_value_range_is_used_per_z(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.full((8, 8), 50), (-100, 0, -95, 5))
    statistic = stat()
    statistic["val_range"] = [0, 200]
    statistic["z_config"] = {"1": {"val_range": [0, 100]}}
    tiler = make_tiler(tmp_path, [statistic], (0, 1))

    written = tiler.tiles_from_geotiffs()

    for p in written:
        hi = 100 if zxy(p)[0] == 1 else 200
        img = np.asarray(Image.open(p).convert("RGBA"))
        assert {tuple(int(v) for v in c) for c in img[img[..., 3] > 0]} == {
            gray(50, 0, hi)
        }


def test_multiband_renders_one_style_per_configured_stat(tmp_path, caplog):
    data = np.stack([np.full((8, 8), v, dtype="float32") for v in (1, 2, 3)])
    write_tif(tmp_path / "in" / "a.tif", data, (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat("a"), stat("b")], (0, 1))

    with caplog.at_level(logging.WARNING):
        tiler.tiles_from_geotiffs()

    assert sorted(p.name for p in (tmp_path / "web_tiles").iterdir()) == ["a", "b"]
    assert "3 band(s) but 2 style(s)" in caplog.text
    with rasterio.open(next((tmp_path / "geotiff").rglob("*.tif"))) as src:
        assert src.count == 3


def test_overwrite_false_skips_existing_tiles(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((8, 8)), (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat()], (0, 1))

    assert tiler.tiles_from_geotiffs()
    assert tiler.tiles_from_geotiffs(overwrite=False) == []


def test_rerun_removes_tiles_that_no_longer_have_data(tmp_path):
    a = write_tif(tmp_path / "in" / "a.tif", np.ones((8, 8)), (-170, 50, -160, 60))
    b = write_tif(tmp_path / "in" / "b.tif", np.ones((8, 8)), (100, 50, 110, 60))
    tiler = make_tiler(tmp_path, [stat(val_range=(0, 2))], (3, 3))
    tms = tiler.tiles.tms
    [tile_a] = tms.tiles(-170, 50, -160, 60, [3])
    [tile_b] = tms.tiles(100, 50, 110, 60, [3])
    tiler.tiles_from_geotiffs()
    assert Path(web_path(tiler, tile_b)).exists()

    # b now has no valid data
    write_tif(Path(b), np.full((8, 8), NODATA), (100, 50, 110, 60))
    tiler.tiles_from_geotiffs(overwrite=True)

    assert Path(web_path(tiler, tile_a)).exists() and Path(a).exists()
    assert not Path(web_path(tiler, tile_b)).exists()
    assert not Path(tiler.tiles.path_from_tile(tile_b, base_dir="geotiff")).exists()


def test_rerun_removes_tiles_whose_input_was_removed(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((8, 8)), (-170, 50, -160, 60))
    b = write_tif(tmp_path / "in" / "b.tif", np.ones((8, 8)), (-100, 50, -90, 60))
    write_tif(tmp_path / "in" / "c.tif", np.ones((8, 8)), (-30, 50, -20, 60))
    tiler = make_tiler(tmp_path, [stat(val_range=(0, 2))], (3, 3))
    [tile_b] = tiler.tiles.tms.tiles(-100, 50, -90, 60, [3])
    tif_b = Path(tiler.tiles.path_from_tile(tile_b, base_dir="geotiff"))
    tiler.tiles_from_geotiffs()
    assert Path(web_path(tiler, tile_b)).exists() and tif_b.exists()

    # b's tile is still inside the area of the remaining inputs
    Path(b).unlink()
    tiler.tiles_from_geotiffs(overwrite=True)

    assert not Path(web_path(tiler, tile_b)).exists()
    assert not tif_b.exists()


def test_tile_geotiffs_use_nan_nodata(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((8, 8)), (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat()], (0, 0))

    tiler.tiles_from_geotiffs()

    with rasterio.open(next((tmp_path / "geotiff").rglob("*.tif"))) as src:
        assert np.isnan(src.nodata)


def test_raster_tiler_finds_tif_and_tiff_inputs(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((4, 4)), (0, 0, 1, 1))
    write_tif(tmp_path / "in" / "sub" / "b.TIFF", np.ones((4, 4)), (1, 0, 2, 1))
    (tmp_path / "in" / "notes.txt").write_text("x")
    tiler = RasterTiler({"dir_input": str(tmp_path / "in")})  # ext_input=.shp

    found = tiler._find_input_geotiffs()

    assert [p.rsplit("/", 1)[-1] for p in found] == ["a.tif", "b.TIFF"]


def test_run_workflow_tiles_geotiffs_and_writes_capabilities(tmp_path, monkeypatch):
    data = np.tile(np.linspace(0, 100, 32, dtype="float32"), (32, 1))
    write_tif(tmp_path / "input" / "a.tif", data, (-150, 60, -140, 70))
    manager = WorkflowManager(
        {
            "dir_input": str(tmp_path / "input"),
            "ext_input": ".tif",
            "dir_web_tiles": str(tmp_path / "web_tiles"),
            "dir_geotiff": str(tmp_path / "geotiff"),
            "filename_rasters_summary": str(tmp_path / "summary.csv"),
            "enable_geotiff_tiling": True,
            # Ignored: staging, rasterization and 3D tiles are for vectors
            "enable_stager": True,
            "enable_raster": True,
            "enable_3dtiles": True,
            "z_range": (0, 3),
            "statistics": [
                {
                    "name": name,
                    "val_range": [0, 100],
                    "palette": ["#0000ff", "#ff0000"],
                    "nodata_val": None,
                }
                # The input has 1 band, so only "value" is rendered
                for name in ["value", "unused_a", "unused_b"]
            ],
        }
    )

    def not_for_geotiffs(*args, **kwargs):
        raise AssertionError("must not run with GeoTIFF tiling")

    monkeypatch.setattr(manager, "run_staging", not_for_geotiffs)
    monkeypatch.setattr(manager, "run_rasterization", not_for_geotiffs)
    monkeypatch.setattr(manager, "run_3d_tiling", not_for_geotiffs)

    manager.run_workflow()

    pngs = list((tmp_path / "web_tiles" / "value" / "WGS1984Quad").rglob("*.png"))
    assert {int(p.parent.parent.name) for p in pngs} == {0, 1, 2, 3}
    assert list((tmp_path / "geotiff" / "WGS1984Quad").rglob("*.tif"))
    capabilities = (tmp_path / "input" / "WMTSCapabilities.xml").read_text()
    assert "value(.png)" in capabilities
    assert "(.tif)" in capabilities
    assert "unused" not in capabilities


@pytest.mark.parametrize("nodata_val", [0, -9999.0, -9999.9, 0.1, -3.4e38, np.nan])
@pytest.mark.parametrize("value_range", [(0, 10), (None, None)])
def test_configured_nodata_val_is_transparent(tmp_path, nodata_val, value_range):
    tile = morecantile.Tile(8, 3, 3)
    tms = morecantile.tms.get("WGS1984Quad")
    data = np.full((16, 16), nodata_val, dtype="float32")
    data[8:] = 5
    data[8:, 8:] = 10
    write_tif(tmp_path / "in" / "a.tif", data, tms.xy_bounds(tile), nodata=None)
    nodata = None if np.isnan(nodata_val) else nodata_val
    tiler = make_tiler(
        tmp_path, [stat(val_range=value_range, nodata_val=nodata)], (3, 3)
    )

    [png] = tiler.tiles_from_geotiffs()

    alpha = np.asarray(Image.open(png))[..., 3]
    assert (alpha[:128] == 0).all()
    assert (alpha[128:] == 255).all()
    # With no configured range, nodata must not stretch the color scale
    lo, hi = (0, 10) if value_range[0] is not None else (5, 10)
    assert rgba(png, 192, 64) == gray(5, lo, hi)
    assert rgba(png, 192, 192) == gray(10, lo, hi)


@pytest.mark.parametrize("file_nodata", [NODATA, -9999.9, None])
@pytest.mark.parametrize("nodata_val", [None, 0, 0.1, -9999])
@pytest.mark.parametrize("val_range", [(0, 100), (None, None), (20, None), (None, 80)])
def test_rerendering_geotiff_tiles_reproduces_web_tiles(
    tmp_path, file_nodata, nodata_val, val_range
):
    data = np.tile(np.linspace(1, 100, 64, dtype="float32"), (64, 1))
    data[:20, :20] = np.nan if file_nodata is None else file_nodata
    if nodata_val is not None:
        data[40:, 40:] = nodata_val
    write_tif(tmp_path / "in" / "a.tif", data, (-150, 60, -140, 70), nodata=file_nodata)
    statistics = [stat(val_range=val_range, nodata_val=nodata_val)]
    config = {"filename_config": str(tmp_path / "config.json")}
    pngs = make_tiler(tmp_path, statistics, (0, 4), **config).tiles_from_geotiffs()
    originals = {p: np.asarray(Image.open(p)) for p in pngs}
    assert originals
    for p in pngs:
        Path(p).unlink()

    # With the default update_ranges=True, unset ends of val_range come from
    # the ranges that tiles_from_geotiffs saved, not from each tile
    make_tiler(tmp_path, statistics, (0, 4), **config).webtiles_from_all_geotiffs()

    for p, original in originals.items():
        np.testing.assert_array_equal(np.asarray(Image.open(p)), original)


def test_webtile_without_a_range_raises(tmp_path):
    # val_range is unset and no data ranges were loaded
    tile = morecantile.Tile(8, 3, 3)
    tiler = make_tiler(tmp_path, [stat(val_range=(None, None))], (0, 3))
    path = Path(tiler.tiles.path_from_tile(tile, "geotiff"))
    write_tif(path, np.ones((8, 8)), tiler.tiles.tms.xy_bounds(tile))

    with pytest.raises(ValueError, match="No value range"):
        tiler.webtile_from_geotiff(str(path))
    assert not Path(web_path(tiler, tile)).exists()


def test_band_without_valid_data_does_not_abort_tiling(tmp_path, caplog):
    data = np.ones((2, 8, 8))
    data[1] = NODATA  # band 2 has no valid pixels
    write_tif(tmp_path / "in" / "a.tif", data, (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat("a"), stat("b")], (0, 1))

    pngs = tiler.tiles_from_geotiffs()

    assert len(pngs) == 2
    assert all("/a/" in p for p in pngs)
    assert tiler.geotiff_tiling_styles() == ["a"]
    assert "Band 2 (b) has no valid data" in caplog.text


def test_band_without_valid_data_still_checks_its_configured_range(tmp_path):
    data = np.ones((2, 8, 8))
    data[1] = NODATA
    write_tif(tmp_path / "in" / "a.tif", data, (-100, 0, -95, 5))
    statistics = [stat("a"), stat("b", val_range=(10, 0))]
    tiler = make_tiler(tmp_path, statistics, (0, 1))

    with pytest.raises(ValueError, match="min"):
        tiler.tiles_from_geotiffs()


def test_progress_is_logged(tmp_path, caplog):
    # rio-tiler warnings are hidden by pdgraster (tested there)
    # Over 512 px without overviews, and z0 is below its native zoom range
    write_tif(tmp_path / "in" / "a.tif", np.ones((600, 600)), (-100, 0, -99, 1))
    caplog.set_level(logging.INFO, logger="pdgworkflow")

    make_tiler(tmp_path, [stat()], (0, 1)).tiles_from_geotiffs()

    for z in (0, 1):
        assert f"Zoom level {z}: wrote 1 web tiles in" in caplog.text
    assert caplog.text.count("have no overviews") == 1


def test_input_crossing_antimeridian_is_tiled_on_both_sides(tmp_path):
    # Alaska Albers, spanning about 175°E to 168°W
    write_tif(
        tmp_path / "in" / "ak.tif",
        np.ones((50, 50)),
        (-1_600_000, 600_000, -900_000, 1_600_000),
        crs="EPSG:3338",
    )
    tiler = make_tiler(tmp_path, [stat(val_range=(0, 2))], (3, 3))

    written = tiler.tiles_from_geotiffs()

    xs = {zxy(p)[1] for p in written}
    assert xs == {0, 15}  # both sides of 180°, nothing in between


@pytest.mark.parametrize(
    "boxes, expected",
    [
        ([(-10, 0, 10, 5)], (-10, 0, 10, 5)),
        # narrower across the Pacific than across 0°
        ([(-150, 0, -140, 5), (100, 10, 110, 20)], (100, 0, -140, 20)),
        ([(-150, 0, -140, 5), (-30, 10, 10, 20)], (-150, 0, 10, 20)),
        ([(-10, 0, 0, 5), (0, 0, 10, 5)], (-10, 0, 10, 5)),
        ([(170, 50, -160, 75)], (170, 50, -160, 75)),
        ([(170, 50, -160, 75), (-170, 40, -150, 60)], (170, 40, -150, 75)),
        ([(160, 0, 175, 5), (-175, 0, -160, 5)], (160, 0, -160, 5)),
        ([(-180, 77, 180, 90)], (-180, 77, 180, 90)),
    ],
)
def test_union_bounds(boxes, expected):
    from pdgworkflow.RasterTiler import _union_bounds

    assert _union_bounds(boxes) == pytest.approx(expected)


def test_bounds_intersect_across_antimeridian():
    from pdgworkflow.RasterTiler import _bounds_intersect

    crossing = (170, 50, -160, 75)
    assert _bounds_intersect(crossing, (-180, 45, -135, 90))
    assert _bounds_intersect(crossing, (135, 45, 180, 90))
    assert not _bounds_intersect(crossing, (0, 45, 45, 90))


def test_non_square_tile_size_is_width_by_height(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((8, 8)), (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat()], (0, 0), tile_size=(512, 256))

    [png] = tiler.tiles_from_geotiffs()

    assert Image.open(png).size == (512, 256)
    with rasterio.open(next((tmp_path / "geotiff").rglob("*.tif"))) as src:
        assert (src.width, src.height) == (512, 256)


def test_range_past_all_data_raises_before_tiling(tmp_path):
    # [-20, null] with every value below -20
    write_tif(tmp_path / "in" / "a.tif", np.full((8, 8), -25), (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat(val_range=(-20, None))], (0, 1))

    with pytest.raises(ValueError, match="min"):
        tiler.tiles_from_geotiffs()
    assert not (tmp_path / "web_tiles").exists()


def test_nodata_val_in_first_input_does_not_hide_second(tmp_path):
    bounds = (-100, 0, -95, 5)
    write_tif(tmp_path / "in" / "a.tif", np.full((8, 8), -9999.0), bounds, nodata=None)
    write_tif(tmp_path / "in" / "b.tif", np.full((8, 8), 2.0), bounds, nodata=None)
    tiler = make_tiler(tmp_path, [stat(val_range=(0, 2), nodata_val=-9999)], (5, 5))

    pngs = tiler.tiles_from_geotiffs()

    assert pngs
    for png in pngs:  # b's value shows, not a transparent hole from a's -9999
        colors = {c for _, c in Image.open(png).convert("RGBA").getcolors()}
        assert gray(2, 0, 2) in colors
        assert colors <= {gray(2, 0, 2), (255, 255, 255, 0)}


def test_saved_ranges_are_replaced_on_rerun(tmp_path):
    src = tmp_path / "in" / "a.tif"
    write_tif(src, np.full((8, 8), 50.0), (-100, 0, -95, 5))
    statistics = [stat()]
    make_tiler(tmp_path, statistics, (0, 1)).tiles_from_geotiffs()
    write_tif(src, np.full((8, 8), 10.0), (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, statistics, (0, 1))

    tiler.tiles_from_geotiffs(overwrite=True)

    assert tiler.get_z_ranges() == {"v": {0: (10.0, 10.0), 1: (10.0, 10.0)}}


def test_summary_records_the_data_range_not_the_configured_one(tmp_path):
    data = np.tile(np.linspace(0, 500, 8), (8, 1))
    write_tif(tmp_path / "in" / "a.tif", data, (-100, 0, -95, 5))
    tiler = make_tiler(tmp_path, [stat(val_range=(None, 100))], (0, 1))

    tiler.tiles_from_geotiffs()

    assert tiler.get_z_ranges() == {"v": {0: (0.0, 500.0), 1: (0.0, 500.0)}}


def test_capabilities_list_styles_of_the_tiled_files(tmp_path):
    # dir_input also has an unrelated 3-band GeoTIFF that isn't tiled
    write_tif(tmp_path / "input" / "other.tif", np.ones((3, 8, 8)), (0, 0, 5, 5))
    tif = write_tif(tmp_path / "tiled" / "a.tif", np.ones((8, 8)), (-100, 0, -95, 5))
    manager = WorkflowManager(
        {
            "dir_input": str(tmp_path / "input"),
            "ext_input": ".tif",
            "dir_web_tiles": str(tmp_path / "web_tiles"),
            "dir_geotiff": str(tmp_path / "geotiff"),
            "filename_rasters_summary": str(tmp_path / "summary.csv"),
            "enable_geotiff_tiling": True,
            "z_range": (0, 1),
            "statistics": [stat("first"), stat("second"), stat("third")],
        }
    )

    manager.run_geotiff_tiling(tif_paths=[tif])
    manager.generate_wmts_capabilities()

    capabilities = (tmp_path / "input" / "WMTSCapabilities.xml").read_text()
    assert "first(.png)" in capabilities
    assert "second" not in capabilities and "third" not in capabilities


def test_geotiff_tiling_needs_statistics(tmp_path):
    write_tif(tmp_path / "in" / "a.tif", np.ones((8, 8)), (-100, 0, -95, 5))
    tiler = RasterTiler(
        {
            "dir_input": str(tmp_path / "in"),
            "dir_web_tiles": str(tmp_path / "web_tiles"),
            "dir_geotiff": str(tmp_path / "geotiff"),
        }
    )

    with pytest.raises(ValueError, match="statistics"):
        tiler.tiles_from_geotiffs()
    assert not (tmp_path / "web_tiles").exists()


def test_loaded_data_ranges_reach_workers_and_keep_configured_ends(tmp_path):
    data = np.tile(np.linspace(0, 500, 8), (8, 1))
    write_tif(tmp_path / "in" / "a.tif", data, (-100, 0, -95, 5))
    statistics = [stat(val_range=(None, 100))]
    make_tiler(tmp_path, statistics, (0, 1)).tiles_from_geotiffs()
    tiler = make_tiler(tmp_path, statistics, (0, 1))

    # as when web tiles are made one z level at a time
    tiler.update_ranges()
    tiler.update_ranges()
    # a worker gets the config dict, as in utilities/viz_workflow.py
    worker = RasterTiler(json.loads(json.dumps(tiler.config.config)))

    for z in (0, 1):
        data_range = worker.config.get("data_ranges")["v"][str(z)]
        assert data_range == [0.0, 500.0]
        assert worker.config.resolve_value_range("v", z, data_range) == (0.0, 100)
    assert worker.config.get_value_range("v") == [None, 100]
