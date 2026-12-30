-- export millesime=2018-04-03
-- i=2018-04-03
-- export my_workspace=/srv/cloudcadastre/parquets/$i/departements/


SET memory_limit = '16GB';
SET max_temp_directory_size = '125GB';
SET file_search_path = getenv('my_workspace');

INSTALL spatial;
LOAD spatial;

-- DuckDB >= 1.5 : une colonne GEOMETRY ne peut plus mélanger plusieurs CRS.
-- On lit la géométrie en WKB brut (BLOB, sans CRS), voir duckdb_convert_pci.sql
SET enable_geoparquet_conversion = false;

.timer on

/*
import des fichiers Parquet
ajout des colonnes millesimes, departement, commune et type_objet
tri par département et commune
*/

CREATE OR REPLACE TEMP TABLE points AS
WITH all_parcelles AS (
    SELECT 
    getenv('millesime') AS millesime,
    CASE 
        WHEN left(commune, 2)::VARCHAR != '97' THEN left(commune, 2) 
        WHEN left(commune, 2)::VARCHAR = '97' THEN left(commune, 3) 
        END AS departement,
        id, commune, prefixe, section, numero, contenance, created, updated, ST_GeomFromWKB(geometry) AS geometry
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
-- always_xy := false : comportement historique conservé volontairement, geometry est en (latitude, longitude)
-- comme dans les fichiers déjà publiés (GeoParquet attend l'inverse). À préciser explicitement avec DuckDB 2.0
 SELECT id, departement, commune, prefixe, section, numero, contenance, created, updated,
        ST_Y(ST_PointOnSurface(ST_Transform(geometry, 'EPSG:'|| geom_srid::text, 'EPSG:4326', always_xy := false))) AS longitude,
        ST_X(ST_PointOnSurface(ST_Transform(geometry, 'EPSG:'|| geom_srid::text, 'EPSG:4326', always_xy := false))) AS latitude,
        ST_PointOnSurface(ST_Transform(geometry, 'EPSG:'|| geom_srid::text, 'EPSG:4326', always_xy := false)) AS geometry FROM
all_parcelles_and_srid;

-- à réactiver avant l'export, sinon les métadonnées GeoParquet ne sont pas écrites
SET enable_geoparquet_conversion = true;

COPY points TO 'cadastre_point_wgs84_cleaned.parquet' (FORMAT 'parquet', COMPRESSION 'zstd', ROW_GROUP_SIZE '100000');
