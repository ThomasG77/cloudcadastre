import os
from datetime import datetime
import json
import duckdb

# my_workspace = os.environ.get('my_workspace')
my_workspace = '/srv/cloudcadastre'

pragma_limit = [
    "PRAGMA memory_limit='20GB'",
    # géométries manipulées en WKB brut (BLOB), voir duckdb_convert_pci.sql
    "SET enable_geoparquet_conversion = false",
]

# Métadonnées GeoParquet écrites à la main : "crs": null = CRS inconnu/mixte.
# Si la clé "crs" est absente, la spécification impose OGC:CRS84, ce qui serait faux ici.
geo_metadata = json.dumps({
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {
        "geometry": {
            "encoding": "WKB",
            "geometry_types": [],
            "crs": None,
            "covering": {"bbox": {
                k: ["geometry_bbox", k] for k in ("xmin", "ymin", "xmax", "ymax")
            }},
        }
    },
})

output_parquet_chunks = [f'''
COPY (
	SELECT * FROM source_unique WHERE departement IN ('2A', '2B')
	ORDER BY "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_2A_2B.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int <= 10
	ORDER BY "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_01_10.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 10 AND "departement"::int <= 25
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_11_25.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 25 AND "departement"::int <= 40
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_26_40.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 40 AND "departement"::int <= 55
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_41_55.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 55 AND "departement"::int <= 70
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_56_70.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 70 AND "departement"::int <= 85
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_71_85.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 85 AND "departement"::int <= 95
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_86_95.parquet' (FORMAT parquet, COMPRESSION zstd);
''',
f'''
COPY (
	SELECT * FROM source_unique WHERE departement NOT IN ('2A', '2B') AND "departement"::int > 95
	ORDER BY  "departement", "commune", "type_objet"[:8], "section")
	TO '{my_workspace}/cloudcadastre_971_976.parquet' (FORMAT parquet, COMPRESSION zstd);
''']

group_parquet_query = [f'''
-- regroupement de tous les fichiers parquet
COPY (
	SELECT * FROM read_parquet('{my_workspace}/cloudcadastre_*.parquet'))
	TO '{my_workspace}/cadastre.parquet' (FORMAT parquet, COMPRESSION zstd, KV_METADATA {{geo: '{geo_metadata}'}});
''']

sql_statements = pragma_limit + output_parquet_chunks + group_parquet_query
#sql_statements = group_parquet_query

start_time = datetime.now()
with duckdb.connect("cadastre.duckdb") as con:
    con.sql("INSTALL SPATIAL;LOAD spatial;") # required extension

    for index, statement in enumerate(sql_statements):
        print(f'{index + 1}/{len(sql_statements)}', statement)
        intermediate_start_time = datetime.now()
        con.sql(statement)
        intermediate_end_time = datetime.now()
        print('Intermediate Duration: {}'.format(intermediate_end_time - intermediate_start_time))
    
end_time = datetime.now()
print('Full Duration: {}'.format(end_time - start_time))
