"""
Workflow Manager for PDG Visualization workflow.

This module provides the WokflowManager class for orchestrating
the complete visualization workflow including staging, rasterization,
and tile generation.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional, Union

# Third-party imports
import click

# Local imports
from .ConfigManager import ConfigManager
from .RasterTiler import RasterTiler
from .StagedTo3DConverter import StagedTo3DConverter
from pdgstaging import TileStager
from pdgstaging import TilePathManager
from pdgstaging import H3GridSummaryGenerator
from pdgstaging import H3SummaryStager
from pdg3dtiles import Cesium3DTile, Tileset, Tile
from .WMTSCapabilitiesGenerator import WMTSCapabilitiesGenerator
from pathlib import Path


# Set up logging
logger = logging.getLogger(__name__)


class WokflowManagerError(Exception):
    """Custom exception for WokflowManager errors."""

    pass


class WorkflowManager:
    """
    Workflow Manager for orchestrating the complete PDG visualization workflow.

    This class manages the entire visualization workflow including:
    - Data staging and preprocessing
    - Rasterization of vector data
    - Tile generation for web mapping
    - 3D tile conversion
    - WMTS capabilities generation

    Args:
        config: Configuration dictionary or ConfigManager instance

    Attributes:
        config (ConfigManager): Configuration manager instance

    Raises:
        WokflowManagerError: When workflow operations fail
        ValueError: When invalid parameters are provided
        TypeError: When incorrect types are provided

    Example:
        >>> config = {"dir_input": "/path/to/input"}
        >>> workflow = WokflowManager(config)
        >>> workflow.run_workflow()
    """

    def __init__(
        self,
        config: Union[Dict[str, Any], ConfigManager, None] = None,
        *,
        log_level: str = "INFO",
    ) -> None:
        """
        Initialize the WokflowManager.

        Args:
            config: Configuration dictionary or ConfigManager instance
            validate_config: Whether to validate configuration on initialization
            log_level: Logging level for the workflow manager

        Raises:
            ValueError: If config is invalid
            TypeError: If config is wrong type
        """
        if isinstance(config, ConfigManager):
            self.config = config
        else:
            self.config = ConfigManager(config)

        self.tiles = TilePathManager(**self.config.get_path_manager_config())

        # Configured names of properties that will be added to each polygon
        # during either staging or rasterization
        self.props = self.config.props

        # Create tiles for the maximum z-level configured
        self.z_level = self.config.get_max_z()

        # Initialize tile stager to None (will be created when needed)
        self.tile_stager = None

        # Initialize raster tiler to None (will be created when needed)
        self.raster_tiler = None

        # Initialize 3D tiler to None (will be created when needed)
        self.cesium_3d_tiler = None

        # Initialize h3_stager  
        self.h3_stager = None

    def run_staging(self) -> bool:
        """
        Run the data staging step of the workflow.

        Args:
            None

        Returns:
            True if staging completed successfully

        Raises:
            WokflowManagerError: If staging fails
            FileNotFoundError: If input directory doesn't exist
        """
        self.tile_stager = self.init_tiler()

        return self.tile_stager.stage_all()
    
    def init_h3_stager(self) -> H3SummaryStager:
        """Initializes and configures the H3 summary stager.

        Reads the H3-specific configuration settings to instantiate an 
        H3GridSummaryGenerator and binds it to a new H3SummaryStager.

        Returns:
            H3SummaryStager: A fully configured stager instance ready to 
                process and save H3 grid summaries.
        """
        h3_cfg = self.config.get_h3_config()
        generator = H3GridSummaryGenerator(
            tiles=self.tiles,
            config=self.config,
            out_base_dir=h3_cfg["out_base_dir"],
            land_polygons_path=h3_cfg["land_polygons_path"],
            area_epsg=h3_cfg["area_epsg"],
            attr_to_sum=h3_cfg["attr_to_sum"],
            attr_to_mean=h3_cfg["attr_to_mean"],
            logger=logger,
        )
        return H3SummaryStager(
            tiles=self.tiles,
            config=self.config,
            out_base_dir=h3_cfg["out_base_dir"],
            out_ext=h3_cfg["out_ext"],
            summary_filename=h3_cfg["summary_filename"],
            generator=generator,
        )

    def run_h3_staging(self) -> bool:
        """Executes the H3 staging process and optional 3D tileset generation.
        
        Initializes the H3 stager if it does not exist, runs the staging process
        using properties defined in the H3 configuration, and builds a level-of-detail 
        (LOD) tree for 3D tiles if the feature is enabled.

        Returns:
            bool: True indicating the staging process completed successfully.
        """
        if not self.h3_stager:
            self.h3_stager = self.init_h3_stager()

        h3_cfg = self.config.get_h3_config()
        self.h3_stager.stage_all(
            h3_res=h3_cfg["h3_res"],
            h3_intersect_cells=h3_cfg["h3_intersect_cells"],
            dissolve_overlaps=h3_cfg["dissolve_overlaps"],
            attr_to_sum=h3_cfg["attr_to_sum"],
            attr_to_mean=h3_cfg["attr_to_mean"],
            land_polygons_path=h3_cfg["land_polygons_path"],
            area_epsg=h3_cfg["area_epsg"],
        )
        h3_3d_enabled = h3_cfg.get("h3_3dtiles", {}).get("enabled", False)
        if h3_3d_enabled:
            print("H3 3D Tiles generation enabled. Building LOD tree...")
            h3_output_dir = Path(h3_cfg["out_base_dir"]) 
            self._generate_h3_3dtiles(h3_cfg["h3_3dtiles"], h3_output_dir)

        return True

    def _extract_tile_nodes(self, tile: Tile, all_layers: list) -> None:
        """Helper to recursively extract Tile objects containing content URIs.

        Args:
            tile (Tile): The current tile node to inspect for content.
            all_layers (list): An accumulator list where tiles with valid 
                content URIs are appended in-place.
        """
        if tile.content and tile.content.uri:
            all_layers.append(tile)
        if tile.children:
            for child in tile.children:
                self._extract_tile_nodes(child, all_layers)

    def _generate_h3_3dtiles(self, cfg: dict, h3_input_dir: Path) -> None:
        """Helper method to convert GPKG H3 summaries into a nested 3D Tileset.

        Args:
            cfg (dict): Configuration settings for the 3D Tileset generation.
            h3_input_dir (Path): The directory path containing the input GeoPackage 
                (GPKG) files with H3 summary data.
        """
        deploy_dir = Path(cfg.get('deploy_dir', 'pdg_3dtiles_release'))
        deploy_dir.mkdir(parents=True, exist_ok=True)
        
        all_h3_tiles = []

        for i in self.config.get_h3_config()["h3_res"]:
            layer_input = h3_input_dir / f"summary_h3r{i}.gpkg"
            
            if not layer_input.exists():
                continue
                
            tile_out_dir = deploy_dir / "h3" / str(i)
            tile_out_dir.mkdir(parents=True, exist_ok=True)
            
            tile = Cesium3DTile()
            tile.save_to = str(tile_out_dir)
            tile.from_file(str(layer_input), crs=self.config.get("input_crs"), z=5.2)
            
            all_h3_tiles.append(tile)

        if not all_h3_tiles:
            print(f"Warning: No GPKG files found in {h3_input_dir} to tile.")
            return

        master_tileset_path = deploy_dir / "tileset.json"
        
        master_tileset = Tileset.from_Cesium3DTiles(all_h3_tiles, str(master_tileset_path))

        all_layers: list[Tile] = []
        self._extract_tile_nodes(master_tileset.root, all_layers)

        all_layers.sort(key=lambda tile: int(tile.content.uri.split('/')[1]))

        if cfg.get('nest_features', False):
            raw_tileset_path = Path(self.config.get("dir_3dtiles")) / "tileset.json"
            
            if raw_tileset_path.exists():
                raw_tileset = Tileset.from_file(raw_tileset_path)
                min_error = min(self.config.get_h3_config()["h3_3dtiles"]["geom_errors"])
                
                raw_tileset.root.refine = 'REPLACE'
                raw_tileset.root.geometricError = min_error
                raw_tileset.to_file(str(raw_tileset_path), minify=False)

                raw_features_node = Tile(
                    boundingVolume=raw_tileset.root.boundingVolume,
                    content={"uri": "raw/tileset.json"}
                )
                all_layers.append(raw_features_node)
            else:
                print(f"Warning: nest_features is True, but {raw_tileset_path} not found.")

        errors = cfg.get('geom_errors', [100000, 50000, 25000, 10000, 5000, 3000, 1000, 500, 150])
        
        for i, tile in enumerate(all_layers):
            tile.refine = 'REPLACE'
            tile.geometricError = errors[i] if i < len(errors) else 5
            tile.children = []

        for i in range(len(all_layers) - 1):
            all_layers[i].children = [all_layers[i+1]]

        master_tileset.root.children = [all_layers[0]] if all_layers else []
        master_tileset.root.geometricError = 10000000.0
        master_tileset.geometricError = 10000000.0

        master_tileset.to_file(str(master_tileset_path), minify=False)


    def init_tiler(self) -> TileStager:
        """
        Initialize the TileStager instance with configured tiles and properties.

        Args:
            None

        Returns:
            TileStager instance configured with tiles and properties

        Raises:
            WokflowManagerError: If initialization fails
            FileNotFoundError: If input directory doesn't exist
        """
        return TileStager(
            tiles=self.tiles,
            props=self.props,
            max_z_level=self.z_level,
        )

    def stage_all(self) -> bool:
        """
        Stage all tiles using the provided TileStager instance.

        Args:
            None

        Returns:
            True if staging completed successfully

        Raises:
            WokflowManagerError: If staging fails
            FileNotFoundError: If input directory doesn't exist
        """
        if not self.tile_stager:
            self.tile_stager = self.init_tiler()

        return self.tile_stager.stage_all()

    def stage(self, path: str) -> bool:
        """
        Stage a single tile using the provided TileStager instance.

        Args:
            path: Tile path to stage

        Returns:
            True if staging completed successfully for the specified tile

        Raises:
            WokflowManagerError: If staging fails
            FileNotFoundError: If input directory doesn't exist
        """
        if not self.tile_stager:
            self.tile_stager = self.init_tiler()

        return self.tile_stager.stage(path=path)

    def stage_source(self, input_path, shard_root, source_key, *, overwrite=False):
        """
        Stage a single source file into shards, filling TMS config from config.

        Args:
            input_path: Source file to stage
            shard_root: Root directory for output shards
            source_key: Safe single path component naming this source under shard_root
            overwrite: Optional, defaults to False. Regenerate shards if they exist

        Returns:
            Sorted list of shard paths from ``pdgstaging.stage_source``
        """
        from pdgstaging import stage_source

        return stage_source(
            input_path,
            shard_root,
            source_key,
            tms_id=self.config.get("tms_id"),
            z=self.config.get_max_z(),
            path_structure=list(self.config.get("tile_path_structure")),
            properties=self.config.props.copy(),
            input_crs=self.config.get("input_crs"),
            tolerance=self.config.get("simplify_tolerance"),
            overwrite=overwrite,
        )

    def run_rasterization(self) -> bool:
        """
        Run the rasterization step of the workflow.

        Args:
            None

        Returns:
            True if rasterization completed successfully

        Raises:
            WokflowManagerError: If rasterization fails
        """
        self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.rasterize_all(overwrite=self.config.should_overwrite())

    def init_raster_tiler(self) -> RasterTiler:
        """
        Initialize the RasterTiler instance with configured tiles and properties.

        Args:
            None

        Returns:
            RasterTiler instance configured with tiles and properties

        Raises:
            WokflowManagerError: If initialization fails
            FileNotFoundError: If input directory doesn't exist
        """
        return RasterTiler(
            config=self.config,
        )

    def rasterize_all(
        self,
        overwrite: bool = True,
    ) -> bool:
        """
        Rasterize all tiles using the provided RasterTiler instance.

        Args:
            Tiler: RasterTiler instance configured with tiles and properties
            overwrite: Whether to overwrite existing raster files

        Returns:
            True if rasterization completed successfully

        Raises:
            WokflowManagerError: If rasterization fails
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.rasterize_all(overwrite=overwrite)

    def rasterize_vectors(self, paths, make_parents=True, overwrite=True) -> bool:
        """
        Rasterize vectors data for tiles.

        Args:
            paths: List of tile paths to rasterize vectors for
            make_parents: Whether to create parent directories if they don't exist
            overwrite: Whether to overwrite existing raster files

        Returns:
            True if vectors rasterization completed successfully

        Raises:
            WokflowManagerError: If vectors rasterization fails
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.rasterize_vectors(
            paths, make_parents=make_parents, overwrite=overwrite
        )

    def rasterize_vector(self, path: str, overwrite=True) -> bool:
        """
        Rasterize vector data for a single tile.

        Args:
            path: Tile path to rasterize vectors for
            overwrite: Whether to overwrite existing raster files

        Returns:
            True if vector rasterization completed successfully for the specified tile

        Raises:
            WokflowManagerError: If vector rasterization fails
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.rasterize_vectors(path, overwrite=overwrite)

    def run_3d_tiling(self) -> bool:
        """
        Run the 3D tile generation step of the workflow.

        Args:
            None

        Returns:
            True if tiling completed successfully

        Raises:
            WokflowManagerError: If tiling fails
            ValueError: If invalid tile format specified
        """
        self.cesium_3d_tiler = self.init_3d_tiling()

        self.cesium_3d_tiler.all_staged_to_3dtiles()
        self.cesium_3d_tiler.make_top_level_tileset()
        return True

    def init_3d_tiling(self) -> StagedTo3DConverter:
        """
        Initialize the StagedTo3DConverter instance for 3D tile generation.

        Args:
            None

        Returns:
            StagedTo3DConverter instance configured with tiles and properties

        Raises:
            WokflowManagerError: If initialization fails
            FileNotFoundError: If input directory doesn't exist
        """
        return StagedTo3DConverter(self.config)

    def generate_3d_tiles(self) -> bool:
        """
        Generate 3D tiles from the staged data.

        Args:
            None

        Returns:
            True if 3D tile generation completed successfully

        Raises:
            WokflowManagerError: If 3D tile generation fails
        """
        if not self.cesium_3d_tiler:
            self.cesium_3d_tiler = self.init_3d_tiling()

        return self.cesium_3d_tiler.all_staged_to_3dtiles()

    def all_staged_to_3dtiles(self) -> None:
        """
        Process all staged vector tiles into 3D tiles.

        Args:
            None

        Returns:
            None
        """
        if not self.cesium_3d_tiler:
            self.cesium_3d_tiler = self.init_3d_tiling()

        return self.cesium_3d_tiler.all_staged_to_3dtiles()

    def staged_to_3dtile(self, path: str) -> None:
        """
        Convert a staged vector tile into a B3DM tile file and a matching
        JSON tileset file.

        Parameters
        ----------
        path : str
            The path to the staged vector tile.

        Returns
        -------
        None
        """
        if not self.cesium_3d_tiler:
            self.cesium_3d_tiler = self.init_3d_tiling()

        return self.cesium_3d_tiler.staged_to_3dtile(path)

    def run_geotiff_tiling(self, tif_paths=None) -> bool:
        """
        Tile input GeoTIFFs into web tiles and per-tile GeoTIFFs (by default, the
        files in ``dir_input`` with extension ``ext_input``), skipping
        staging and rasterization. See
        ``RasterTiler.tiles_from_geotiffs``.

        Args:
            tif_paths: Optional files, directory, or {"path", "ext"} dict
                to tile instead of ``dir_input``.

        Returns:
            True when tiling finishes.
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()
        self.raster_tiler.tiles_from_geotiffs(tif_paths)
        return True

    def parent_3d_tiles(self, tiles, bv_limit=None) -> None:
        """
        Get the parent directories of all 3D tiles.

        Returns
        -------
        None
        """
        if not self.cesium_3d_tiler:
            self.cesium_3d_tiler = self.init_3d_tiling()

        return self.cesium_3d_tiler.parent_3dtiles_from_children(
            tiles, bv_limit=bv_limit
        )

    def make_top_level_tileset(self) -> None:
        """
        Create a top-level tileset for the 3D tiles.

        Returns
        -------
        None
        """
        if not self.cesium_3d_tiler:
            self.cesium_3d_tiler = self.init_3d_tiling()

        return self.cesium_3d_tiler.make_top_level_tileset()

    def generate_wmts_capabilities(self) -> bool:
        """
        Generate WMTS capabilities document.
        """
        max_z = self.config.get_max_z()
        tms_id = self.config.get("tms_id")
        title = self.config.get("title")
        base_url = "https://arcticdata.io/data/"
        doi = self.config.get("doi")
        paths = self.config.get_path_manager_config()
        input_dir = paths["base_dirs"]["input"]["path"]

        try:
            bbox_vals = self.tiles.get_total_bounding_box("web_tiles", max_z)
            bbox = {
                "left": bbox_vals[0],
                "bottom": bbox_vals[1],
                "right": bbox_vals[2],
                "top": bbox_vals[3],
            }
        except ValueError:
            logger.warning(
                "Bounding box could not be retrieved for WMTSCapabilities.xml; using global extent."
            )
            bbox = None

        try:
            generator = WMTSCapabilitiesGenerator(
                title=title,
                base_url=base_url,
                doi=doi,
                tile_matrix_set_id=tms_id,
                max_z_level=max_z,
                bounding_box=bbox,
            )
        except ValueError as e:
            logger.error("Failed to initialize WMTSCapabilitiesGenerator: %s", e)

        # Add Staged layer
        if self.config.is_stager_enabled():
            ext = self.config.get("ext_staged")
            dir_staged = paths["base_dirs"]["staged"]["path"]

            generator.add_layer(
                layer_title=f"{title} {ext}",
                layer_identifier=f"{title}({ext})",
                tile_format=ext,
                url_postfix=dir_staged,
            )

        # Add Raster .tif layer (also written by GeoTIFF tiling)
        geotiff_tiling = self.config.is_geotiff_tiling_enabled()
        if self.config.is_raster_enabled() or geotiff_tiling:
            ext = ".tif"
            dir_geotiff = paths["base_dirs"]["geotiff"]["path"]
            generator.add_layer(
                layer_title=f"{title} {ext}",
                layer_identifier=f"{title}({ext})",
                tile_format=ext,
                url_postfix=dir_geotiff,
            )

        # Add Web Tiles layers (png)
        if self.config.is_web_tiles_enabled() or geotiff_tiling:
            stats_names = self.config.get_stat_names()
            if geotiff_tiling and not self.config.is_raster_enabled():
                # Only the styles that GeoTIFF tiling rendered (one per band)
                if not self.raster_tiler:
                    self.raster_tiler = self.init_raster_tiler()
                stats_names = self.raster_tiler.geotiff_tiling_styles()
            ext = self.config.get("ext_web_tiles")
            for layer_name in stats_names:
                dir_web_tiles = paths["base_dirs"]["web_tiles"]["path"]
                generator.add_layer(
                    layer_title=f"{title} {layer_name}",
                    layer_identifier=f"{title}{layer_name}({ext})",
                    tile_format=ext,
                    url_postfix=f"{dir_web_tiles}/{layer_name}",
                )

        xml_txt = generator.generate_capabilities()
        out_dir = Path(input_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / "WMTSCapabilities.xml"
        out_path.write_text(xml_txt, encoding="utf-8")
        logger.info("WMTS capabilities written to %s", out_path)
        return True

    def run_workflow(self) -> None:
        """
        Run the complete visualization workflow.

        This method orchestrates all workflow steps in the correct order:
        1. Data staging
        2. Rasterization
        3. Tile generation
        4. 3D conversion (if configured)
        5. WMTS capabilities generation

        Args:
            None

        Returns:
            Dictionary with success status for each workflow step

        Raises:
            WokflowManagerError: If workflow fails
        """

        if self.config.is_stager_enabled():
            logger.info("Staging enabled, starting tile staging...")
            self.run_staging()

        if self.config.is_raster_enabled():
            logger.info("Rasterization enabled, starting rasterization process...")
            self.run_rasterization()

        if self.config.is_3dtiles_enabled():
            logger.info("3D tiles enabled, starting 3D tile generation...")
            self.run_3d_tiling()

        if self.config.is_geotiff_tiling_enabled():
            logger.info("GeoTIFF tiling enabled, tiling input GeoTIFFs...")
            self.run_geotiff_tiling()

        if self.config.is_generate_wmtsCapabilities_enabled() and (
            self.config.is_stager_enabled()
            or self.config.is_raster_enabled()
            or self.config.is_web_tiles_enabled()
            or self.config.is_geotiff_tiling_enabled()
        ):
            logger.info("Generating WMTSCapabilities.xml ")
            self.generate_wmts_capabilities()

        if self.config.is_h3_enabled():
            logger.info("H3 summary enabled, starting H3 summary generation...")
            self.run_h3_staging()

    def get_filenames_from_dir(self, base_dir, z=None):
        """
        Given the name of a base directory that has been saved to this Path
        Manager, get all of the files within that directory that have the
        associated extension.

        Parameters
        ----------
        base_dir : str
            The name of the base directory.

        z : int, optional
            The zoom level to get the files for. If not provided, files
            from all zoom levels will be returned.

        Returns
        -------
        paths : list
            A list of paths to the files in the base directory.
        """
        return self.tiles.get_filenames_from_dir(base_dir, z=z)

    def rasterize_max_z_level(self, overwrite: bool = True) -> int:
        """
        Wrapper to rasterize only the maximum z-level tiles from staged vectors.

        Args:
            overwrite: Whether to overwrite existing GeoTIFF files

        Returns:
            Number of tiles successfully rasterized

        Raises:
            WokflowManagerError: If rasterization fails
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.rasterize_max_z_level(overwrite=overwrite)

    def rasterize_composite_z_level(self, z: int, overwrite: bool = True) -> int:
        """
        Wrapper to create composite (parent) GeoTIFF tiles for a specific z-level.

        Args:
            z: The z-level to create composite tiles for
            overwrite: Whether to overwrite existing GeoTIFF files

        Returns:
            Number of parent tiles successfully created

        Raises:
            WokflowManagerError: If composite tile creation fails
            ValueError: If z-level is invalid
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.rasterize_composite_z_level(z, overwrite=overwrite)

    def create_web_tiles_for_z_level(
        self, z: int, update_ranges: bool = True, overwrite: bool = True
    ) -> int:
        """
        Wrapper to create web tiles for a specific z-level from GeoTIFF tiles.

        Args:
            z: The z-level to create web tiles for
            update_ranges: Whether to update value ranges before creating tiles
            overwrite: Whether to overwrite existing web tiles

        Returns:
            Number of web tiles successfully created

        Raises:
            WokflowManagerError: If web tile creation fails
            ValueError: If z-level is invalid
        """
        if not self.raster_tiler:
            self.raster_tiler = self.init_raster_tiler()

        return self.raster_tiler.create_web_tiles_for_z_level(
            z, update_ranges=update_ranges, overwrite=overwrite
        )


# CLI interface
@click.group()
@click.option(
    "--config",
    "-c",
    type=click.Path(exists=True),
    help="Configuration file path",
)
@click.option(
    "--log-level",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]),
    default="INFO",
    help="Logging level",
)
@click.pass_context
def cli(ctx: click.Context, config: Optional[str], log_level: str) -> None:
    """PDG Visualization Workflow Manager CLI."""


if __name__ == "__main__":
    cli()
