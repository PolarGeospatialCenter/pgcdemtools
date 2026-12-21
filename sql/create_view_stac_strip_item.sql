CREATE OR REPLACE VIEW dem.stac_strip_item AS (
WITH canonical_strips AS (
    -- Contains one row for each strip item that should be created
    -- NOTE: dem_id is not unique in dem.strip_dem_all. It appears to be unique in dem.strip_dem_release, however this
    -- may change in the future. Use a combination of dem_id & stripdemid (includes SETSM version) to
    -- ensure the correct rows from these tables are joined (e.g. USING (dem_id, stripdemid) ).
    SELECT
        CASE
            WHEN s2s_ver='4.2' THEN format('%s-strips-s2s042-2m'::text, sd_release.project)
            ELSE format('%s-strips-s2s041-2m'::text, sd_release.project)
        END AS collection,
        dem_id AS item_id,
        dem_id,
        stripdemid
    FROM dem.strip_dem_release AS sd_release
    WHERE license = 'public'
),

href_parts AS (
    -- Contains all the information necessary to construct link and asset hrefs
    SELECT
        collection,
        item_id,
        'https://pgc-opendata-dems.s3.us-west-2.amazonaws.com' AS base_url,
        's3://pgc-opendata-dems' AS base_s3_url,
        split_part(collection, '-', 1) AS domain,
        split_part(collection, '-', 2) AS kind,
        split_part(collection, '-', 3) AS release_version,
        split_part(collection, '-', 4) AS resolution_str,
        sd_release.geocell AS geocell
    FROM canonical_strips

        LEFT JOIN dem.strip_dem_release AS sd_release
            USING (dem_id, stripdemid)
),

collection_title_lookup AS (
    SELECT *
    FROM (
        VALUES
            ('arcticdem-strips-s2s041-2m', 'ArcticDEM 2m DEM Strips, version s2s041'),
            ('earthdem-strips-s2s041-2m', 'EarthDEM 2m DEM Strips, version s2s041'),
            ('rema-strips-s2s041-2m', 'REMA 2m DEM Strips, version s2s041'),
            ('arcticdem-strips-s2s042-2m','ArcticDEM 2m DEM Strips, version s2s042'),
            ('earthdem-strips-s2s042-2m','EarthDEM 2m DEM Strips, version s2s042'),
            ('rema-strips-s2s042-2m','REMA 2m DEM Strips, version s2s042')
    ) AS collection_title(collection, title)
),

links AS (
    -- STAC links object
    SELECT
        collection,
        item_id,
        jsonb_build_array(
            jsonb_build_object(
                'rel', 'self',
                'href', concat_ws('/', base_url, domain, kind, release_version, resolution_str, geocell, item_id) || '.json',
                'type', 'application/geo+json'
            ),
            jsonb_build_object(
                'rel', 'parent',
                'title', format('Geocell %s', geocell),
                'href', concat_ws('/', base_url, domain, kind, release_version, resolution_str, geocell) || '.json',
                'type', 'application/json'
            ),
            jsonb_build_object(
                'rel', 'collection',
                'title', collection_title_lookup.title,
                'href', concat_ws('/', base_url, domain, kind, release_version, resolution_str) || '.json',
                'type', 'application/json'
            ),
            jsonb_build_object(
                'rel', 'root',
                'title', 'PGC Data Catalog',
                'href', concat_ws('/', base_url, 'pgc-data-stac.json'),
                'type', 'application/json'
            )
        ) AS content
    FROM href_parts

        LEFT JOIN collection_title_lookup
            USING (collection)
),

strip_properties AS (
    -- STAC properties object for strips
    SELECT
        collection,
        item_id,
        jsonb_build_object(
            -- Common properties
            'title', item_id,
            'created', to_char(sd_release.cr_date AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), -- Field is truncated to date, existing items include H:M:S
            'license', 'CC-BY-4.0',
            'published', to_char(sd_release.release_date AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), -- Field is truncated to date, existing items include H:M:S
            'description', 'Digital surface models from photogrammetric elevation extraction using the SETSM algorithm.  The DEM strips are a time-stamped product suited to time-series analysis.',
            'instruments', jsonb_build_array(sd_release.sensor1, sd_release.sensor2),
            'constellation', 'maxar',
            'datetime', to_char(least(sd_release.avgacqtm1, sd_release.avgacqtm2) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
            'start_datetime', to_char(least(sd_release.avgacqtm1, sd_release.avgacqtm2) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
            'end_datetime', to_char(greatest(sd_release.avgacqtm1, sd_release.avgacqtm2) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),

            -- Projection properties
            'gsd', primary_asset.gsd,
            'proj:code', primary_asset.proj_code,
            'proj:shape', primary_asset.proj_shape,
            'proj:transform', primary_asset.proj_transform,
            'proj:bbox', primary_asset.proj_bbox,
            'proj:geometry', primary_asset.proj_geometry,
            'proj:centroid', jsonb_build_object(
                'lat', round(primary_asset.proj_centroid[0]::NUMERIC, 6),
                'lon', round(primary_asset.proj_centroid[1]::NUMERIC, 6)
            ),

            -- PGC properties
            'pgc:rmse', round(sd_release.rmse::NUMERIC, 6),
            'pgc:is_lsf', sd_release.is_lsf,
            'pgc:geocell', sd_release.geocell,
            'pgc:pairname', sd_release.pairname,
            'pgc:image_ids', json_build_array(sd_release.catalogid1, sd_release.catalogid2),
            'pgc:is_xtrack', sd_release.is_xtrack,
            'pgc:stripdemid', sd_release.stripdemid,
            'pgc:s2s_version', sd_release.s2s_ver,
            'pgc:avg_sun_elevs', json_build_array(
                round(sd_release.avg_sunel1::NUMERIC, 6),
                round(sd_release.avg_sunel2::NUMERIC, 6)
            ),
            'pgc:setsm_version', sd_release.algm_ver,
            'pgc:cloud_area_sqkm', round(sd_release.cloud_area::NUMERIC, 6),
            'pgc:valid_area_sqkm', round(sd_release.valid_area::NUMERIC, 6),
            'pgc:water_area_sqkm', round(sd_release.water_area::NUMERIC, 6),
            'pgc:cloud_area_percent', round(sd_release.cloud_perc::NUMERIC, 6),
            'pgc:valid_area_percent', round(sd_release.valid_perc::NUMERIC, 6),
            'pgc:water_area_percent', round(sd_release.water_perc::NUMERIC, 6),
            'pgc:avg_convergence_angle', round(sd_release.avgconvang::NUMERIC, 6),
            'pgc:masked_matchtag_density', round(sd_release.mask_dens::NUMERIC, 6),
            'pgc:valid_area_matchtag_density', round(sd_release.valid_dens::NUMERIC, 6),
            'pgc:avg_expected_height_accuracy', round(sd_release.avg_ht_acc::NUMERIC, 6)
        ) AS content
    FROM canonical_strips

        LEFT JOIN dem.strip_dem_release AS sd_release
            USING (dem_id, stripdemid)

        LEFT JOIN (
            SELECT * FROM dem.stac_raster_asset_info WHERE asset_key = 'dem'
        ) AS primary_asset
            USING (collection, item_id)
),

strip_assets AS (
-- STAC properties object for strips
-- Assumes all strip collections have the same assets
    SELECT
        collection,
        item_id,

        jsonb_build_object(
            'title', '10m hillshade',
            'href', href.partial_https || '_dem_10m_shade.tif',
            'type', 'image/tiff; application=geotiff; profile=cloud-optimized',
            'roles', '["overview", "visual"]'::jsonb,
            'alternate', jsonb_build_object(
                's3', json_build_object('href', href.partial_s3 || '_dem_10m_shade.tif')
            ),
            -- 'unit' property omitted
            'nodata', 0,
            'data_type', 'uint8',
            -- Projection properties
            'gsd', secondary_asset.gsd,
            'proj:code', secondary_asset.proj_code,
            'proj:shape', secondary_asset.proj_shape,
            'proj:transform', secondary_asset.proj_transform,
            'proj:bbox', secondary_asset.proj_bbox,
            'proj:geometry', secondary_asset.proj_geometry,
            'proj:centroid', jsonb_build_object(
                'lat', round(secondary_asset.proj_centroid[0]::NUMERIC, 6),
                'lon', round(secondary_asset.proj_centroid[1]::NUMERIC, 6)
            )
        ) AS hillshade,

        jsonb_build_object(
            'title', 'Masked 10m hillshade',
            'href', href.partial_https || '_dem_10m_shade_masked.tif',
            'type', 'image/tiff; application=geotiff; profile=cloud-optimized',
            'roles', '["overview", "visual"]'::jsonb,
            'alternate', jsonb_build_object(
                's3', json_build_object('href', href.partial_s3 || '_dem_10m_shade_masked.tif')
            ),
            -- 'unit' property omitted
            'nodata', 0,
            'data_type', 'uint8',
            -- Projection properties
            'gsd', secondary_asset.gsd,
            'proj:code', secondary_asset.proj_code,
            'proj:shape', secondary_asset.proj_shape,
            'proj:transform', secondary_asset.proj_transform,
            'proj:bbox', secondary_asset.proj_bbox,
            'proj:geometry', secondary_asset.proj_geometry,
            'proj:centroid', jsonb_build_object(
                'lat', round(secondary_asset.proj_centroid[0]::NUMERIC, 6),
                'lon', round(secondary_asset.proj_centroid[1]::NUMERIC, 6)
            )
        ) AS hillsahde_masked,

        jsonb_build_object(
            'title', '2m DEM',
            'href', href.partial_https || '_dem.tif',
            'type', 'image/tiff; application=geotiff; profile=cloud-optimized',
            'roles', '["data"]'::jsonb,
            'alternate', jsonb_build_object(
                's3', jsonb_build_object('href', href.partial_s3 || '_dem.tif')
            ),
            'unit', 'meter',
            'nodata', -9999,
            'data_type', 'float32'
        ) AS dem,

        jsonb_build_object(
            'title', 'Valid data mask',
            'href', href.partial_https || '_bitmask.tif',
            'type', 'image/tiff; application=geotiff; profile=cloud-optimized',
            'roles', '["metadata", "data-mask", "land-water", "water-mask", "cloud"]'::jsonb,
            'alternate', jsonb_build_object(
                's3', jsonb_build_object('href', href.partial_s3 || '_bitmask.tif')
            ),
            'nodata', 1,
            'data_type', 'uint8'
        ) AS mask,

        jsonb_build_object(
            'title', 'Match point mask',
            'href', href.partial_https || '_matchtag.tif',
            'type', 'image/tiff; application=geotiff; profile=cloud-optimized',
            'roles', '["metadata", "matchtag"]'::jsonb,
            'alternate', jsonb_build_object(
                's3', jsonb_build_object('href', href.partial_s3 || '_matchtag.tif')
            ),
            'nodata', 0,
            'data_type', 'uint8'
        ) AS matchtag,

        jsonb_build_object(
            'title', 'Metadata',
            'href', href.partial_https || '_mdf.txt',
            'type', 'text/plain',
            'roles', '["metadata"]'::jsonb,
            'alternate', jsonb_build_object(
                's3', jsonb_build_object('href', href.partial_s3 || '_mdf.txt')
            )
        ) AS metadata,

        jsonb_build_object(
            'title', 'Readme',
            'href', href.partial_https || '_readme.txt',
            'type', 'text/plain',
            'roles', '["metadata"]'::jsonb,
            'alternate', jsonb_build_object(
                    's3', jsonb_build_object('href', href.partial_s3 || '_readme.txt')
            )
        ) AS readme

    FROM canonical_strips

        LEFT JOIN (
            SELECT *
            FROM dem.stac_raster_asset_info
            WHERE asset_key = 'hillshade'
        ) AS secondary_asset
            USING (collection, item_id)

        LEFT JOIN (
            SELECT
                collection,
                item_id,
                concat_ws('/', base_url, domain, kind, release_version, resolution_str, geocell, item_id) AS partial_https,
                concat_ws('/', base_s3_url, domain, kind, release_version, resolution_str, geocell, item_id) AS partial_s3
            FROM href_parts
        ) AS href
            USING (collection, item_id)
),

strip_items AS (
    SELECT
        collection::TEXT,
        item_id::TEXT,
        jsonb_build_object(
            'id', item_id,
            'bbox', st_asgeojson(sd_release.wkb_geometry, options := 1)::jsonb->'bbox',
            'type', 'Feature',
            'links', links.content,
            'assets', jsonb_build_object(
                'hillshade', strip_assets.hillshade,
                'hillshade_masked', strip_assets.hillsahde_masked,
                'dem', strip_assets.dem,
                'mask', strip_assets.mask,
                'matchtag', strip_assets.matchtag,
                'metadata', strip_assets.metadata,
                'readme', strip_assets.readme
            ),
            'geometry', st_asgeojson(sd_release.wkb_geometry, maxdecimaldigits := 6)::jsonb,
            'collection', collection,
            'properties', strip_properties.content,
            'stac_version', '1.1.0',
            'stac_extensions', json_build_array(
                'https://stac-extensions.github.io/projection/v2.0.0/schema.json',
                'https://stac-extensions.github.io/alternate-assets/v1.2.0/schema.json'
            )
        ) AS content
    FROM canonical_strips

        LEFT JOIN dem.strip_dem_release AS sd_release
            USING (dem_id, stripdemid)

        LEFT JOIN links
            USING (collection, item_id)

        LEFT JOIN strip_properties
            USING (collection, item_id)

        LEFT JOIN strip_assets
            USING (collection, item_id)
)

SELECT * FROM strip_items
);

COMMENT ON VIEW dem.stac_strip_item IS 'Static STAC items for public strip DEMs';

ALTER VIEW dem.stac_strip_item OWNER TO pgc_gis_admin;

GRANT SELECT ON dem.stac_strip_item TO pgc_users;
