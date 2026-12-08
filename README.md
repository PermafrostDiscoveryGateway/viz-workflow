# Viz-workflow: the Permafrost Discovery Gateway geospatial data visualization workflow

- **Authors**: Robyn Thiessen-Bock; Juliet Cohen; Matthew B. Jones; Kastan Day; Lauren Walker; Rushiraj Nenuji; Alyona Kosobokova; Jim Regetz
- **DOI**: [10.18739/A2MP4VQ5B](https://ezid.cdlib.org/id/doi:10.18739/A2MP4VQ5B)
- **License**: [Apache 2](https://opensource.org/license/apache-2-0/)
- [Package source code on GitHub](https://github.com/PermafrostDiscoveryGateway/viz-workflow)
- [Submit bugs and feature requests](https://github.com/PermafrostDiscoveryGateway/viz-workflow/issues/new)

The Permafrost Discovery Gateway visualization workflow uses [viz-staging](https://github.com/PermafrostDiscoveryGateway/viz-staging), [viz-raster](https://github.com/PermafrostDiscoveryGateway/viz-raster/tree/main), and [viz-3dtiles](https://github.com/PermafrostDiscoveryGateway/viz-3dtiles) in parallel using Ray Core and Ray workflows. An alternative workflow that uses `Docker` and `parsl` for parallelization is currently under development.

For OGDC on Kubernetes, invoke the lower packages directly with one explicit function call per operation. `WorkflowManager` remains the local sequential compatibility layer; it does not schedule Kubernetes work.

![PDG workflow summary](docs/images/viz_workflow.png)

## Citation

Cite this software as:

> Robyn Thiessen-Bock, Juliet Cohen, Matthew B. Jones, Kastan Day, Lauren Walker, Rushiraj Nenuji, Alyona Kosobokova, Jim Regetz. 2026. Viz-workflow: the Permafrost Discovery Gateway geospatial data visualization workflow (version 1.1.1). Arctic Data Center. doi:10.18739/A2MP4VQ5B

## Operations

Each method calls one lower-package function and fills the shared options (tile matrix set, z range, statistics, versions) from the config.

| Method | Calls |
| --- | --- |
| `WorkflowManager(config).stage_source(input_path, shard_root, source_key)` | `pdgstaging.stage_source` |
| `RasterTiler(config).rasterize_tile(input_path, output_path, bounds=...)` | `pdgraster.rasterize_tile` |
| `StagedTo3DConverter(config).convert_leaf(input_path, content_output, tileset_output)` | `pdg3dtiles.convert_leaf` |

## H3 summaries

Set `enable_h3` to summarize the staged tiles (or the input files when staging is disabled) into H3 cells. `run_workflow()` does this last; `WorkflowManager(config).run_h3_staging()` runs it alone. Summaries are written to `dir_h3` as `summary_h3r<resolution>.gpkg`, and the 3D tileset to `h3_3dtiles.deploy_dir` unless `h3_3dtiles.enabled` is false.

```json
{
  "enable_h3": true,
  "h3_res": [4, 5, 6],
  "h3_intersect_cells": true,
  "h3_dissolve_overlaps": false,
  "h3_attr_to_sum": {"split_across_cells": ["area_m2"], "anchor_to_centroid": ["count"]},
  "h3_attr_to_mean": ["depth"],
  "h3_3dtiles": {"enabled": false}
}
```

All `h3_*` options and their defaults are documented in `ConfigManager`; the algorithm is described in [viz-staging](https://github.com/PermafrostDiscoveryGateway/viz-staging/blob/develop/docs/h3_summaries_algorithm.md).

## Tiling GeoTIFF inputs

Set `enable_geotiff_tiling` to tile GeoTIFFs in `dir_input` directly, without staging or rasterizing vectors. Staging, rasterization and 3D tiles work on vectors, so they are always skipped when it is set, even if `enable_stager`, `enable_raster` or `enable_3dtiles` is true. `run_workflow()` writes PNG web tiles to `dir_web_tiles` and a float GeoTIFF per tile (NaN for no data) to `dir_geotiff`, using the same `tms_id`, `z_range` and `tile_path_structure` as the rest of the workflow, then generates `WMTSCapabilities.xml`. `WorkflowManager(config).run_geotiff_tiling()` runs this step alone. Each tile is made with two `pdgraster` operations, `tile_from_rasters` and `render_geotiff_tile`, which can also be called directly (see [viz-raster](https://github.com/PermafrostDiscoveryGateway/viz-raster)).

The GeoTIFFs can be in any CRS and can overlap or have gaps between them. Every location with valid data in any input appears in the tiles. Where inputs overlap, each pixel takes its value from the first file (in path order) that has valid data there; values from the other files at that pixel are not used. To control which file wins, name the files accordingly or pass an ordered list to `run_geotiff_tiling(tif_paths=[...])`.

Band *i* of the inputs is rendered with `statistics[i]`: its `name` is the web tile style, and its `palette`, `val_range` (including `z_config`) and `nodata_val` are applied. Leave an end of `val_range` as `null` to use the min/max across all inputs. All ranges are worked out before any tile is written, and tiling stops with an error if one can't be: the min is greater than the max (for example a configured min above all the data), or an end is `null` and the band has no valid data. Pixels that are masked, or equal to the GeoTIFF's nodata value or `nodata_val`, are transparent; where inputs overlap, they don't hide data in the other inputs. For example:

```json
{
  "enable_geotiff_tiling": true,
  "dir_input": "input",
  "ext_input": ".tif",
  "z_range": [0, 10],
  "statistics": [
    {"name": "temperature", "val_range": [-20, null], "palette": ["#440154", "#21918c", "#fde725"], "nodata_val": null}
  ]
}
```

## Usage

Requires Python version `3.11` or `3.12`.

To run the visualization workflow with Ray on the National Center for Supercomputing Applications Delta server, see documentation in [`PermafrostDiscoveryGateway/viz-info/09_iwp-workflow`](https://github.com/PermafrostDiscoveryGateway/viz-info/blob/main/09_iwp-workflow.md)

### Port Forward Ray Dashboard

1. Login to a login node on Delta server

```
ssh <👉YOUR_NCSA_USERNAME👈>@login.delta.ncsa.illinois.edu
```
2. Start a Slurm job. `cpus-per-task` must be large (128 maximum on Delta) for Ray to scale well. 

```
# max CPU node request (for single node)
srun --account=<👉YOUR_CPU_ACCOUNT👈> --partition=cpu \
--nodes=1 --tasks=1 --tasks-per-node=1 \
--cpus-per-task=128 --mem=240g \
--time=02:00:00 \
--pty bash
```

3. Then SSH into the compute node you have running Ray. 

```
ssh cn001 (for example)
```
Forward port from compute node to your local personal computer:
```
ssh -L 8265:localhost:8265 <local_username>@<your_locaL_machine> 

# Navigate your web browser to: localhost:8265/
```

## License

```
Copyright [2013] [Regents of the University of California]

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```
