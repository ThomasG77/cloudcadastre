-- export millesime=2018-04-03
-- i=2018-04-03
-- export my_workspace=/srv/cloudcadastre/parquets/$i/departements/


SET memory_limit = '16GB';
SET max_temp_directory_size = '125GB';
SET file_search_path = getenv('my_workspace');

INSTALL spatial;
LOAD spatial;

.timer on

/*
import des fichiers Parquet
ajout des colonnes millesimes, departement, commune et type_objet
tri par département et commune
*/

COPY (
WITH all_parcelles AS (
    SELECT 
    getenv('millesime') AS millesime,
    CASE 
        WHEN left(commune, 2)::VARCHAR != '97' THEN left(commune, 2) 
        WHEN left(commune, 2)::VARCHAR = '97' THEN left(commune, 3) 
        END AS departement,
        id, commune, prefixe, section, numero, contenance, created, updated, geometry
FROM read_parquet(getenv('my_workspace') || '/**/parcelles.parquet')
),
all_parcelles_and_srid AS (
    SELECT *, CASE 
        WHEN "departement" NOT IN ('971', '972', '973', '974', '976', '00') THEN 2154
        WHEN "departement" IN ('971', '972') THEN 5490
        WHEN "departement" = '973' THEN 2972
        WHEN "departement" = '974' THEN 2975
        WHEN "departement" = '976' THEN 4471
        WHEN "departement" = '000' THEN 0
    END AS geom_srid
    FROM all_parcelles
)
 SELECT id, departement, commune, prefixe, section, numero, contenance, created, updated,
        ST_Y(ST_PointOnSurface(ST_Transform(geometry, 'EPSG:'|| geom_srid::text, 'EPSG:4326'))) AS longitude,
        ST_X(ST_PointOnSurface(ST_Transform(geometry, 'EPSG:'|| geom_srid::text, 'EPSG:4326'))) AS latitude,
        ST_PointOnSurface(ST_Transform(geometry, 'EPSG:'|| geom_srid::text, 'EPSG:4326')) AS geometry FROM
all_parcelles_and_srid
) TO 'cadastre_point_wgs84_cleaned.parquet' (FORMAT 'parquet', COMPRESSION 'zstd', ROW_GROUP_SIZE '100000');
