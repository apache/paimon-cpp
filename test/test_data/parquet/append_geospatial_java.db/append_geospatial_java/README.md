Table: append_geospatial_java
Writer: Apache Paimon Java at commit 1f4e1a6b18

This unpartitioned append-only Parquet table was written through the Apache
Paimon Java `Catalog` / `BatchTableWrite` / `BatchTableCommit` APIs to test
cross-language geospatial schema, WKB value, and null-predicate compatibility.

Schema:
id INT
geom GEOMETRY(EPSG:3857)
geog GEOGRAPHY(OGC:CRS84, karney)
geometries ARRAY<GEOMETRY(OGC:CRS84)>
nested ROW<a GEOMETRY(EPSG:4326), b GEOGRAPHY(EPSG:4326, vincenty)>

Options:
bucket = -1
file.format = parquet

Rows (snapshot-1, written by Java Paimon):
POINT_1_2_WKB = 0101000000000000000000f03f0000000000000040 (POINT (1 2))
POINT_3_4_WKB = 010100000000000000000008400000000000001040 (POINT (3 4))

id 1: geom=POINT_1_2_WKB, geog=POINT_3_4_WKB, geometries=[POINT_1_2_WKB, null, POINT_3_4_WKB], nested=(POINT_1_2_WKB, POINT_3_4_WKB)
id 2: geom=null, geog=POINT_1_2_WKB, geometries=[], nested=(null, POINT_1_2_WKB)
id 3: geom=POINT_3_4_WKB, geog=null, geometries=null, nested=null
