-- One JSON document with all shapes. The server may cut a long answer short; then the run stops.
SELECT feature.properties.FMZK_ID AS part_id,
       feature.properties.BW_GEB_ID AS building_id,
       feature.properties.LAYER AS kind,
       feature.properties.HOEHE_DGM AS ground_height,
       feature.properties.O_KOTE AS eaves_height,
       feature.properties.U_KOTE AS underside_height,
       CASE WHEN numberReturned = numberMatched THEN CAST(to_json(feature.geometry) AS VARCHAR)
            ELSE error('the server returned only a part of the shapes') END AS geometry
FROM (SELECT unnest(features) AS feature, numberReturned, numberMatched FROM raw)
