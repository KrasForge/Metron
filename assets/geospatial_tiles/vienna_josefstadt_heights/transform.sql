-- Not here: parts that start above the ground, like passages and roofs, and parts without a height, like gateways.
SELECT part_id AS id, round(eaves_height - ground_height, 2) AS height, geometry
FROM parts
WHERE underside_height IS NULL AND eaves_height > ground_height
