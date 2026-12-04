-- Migration 6: Reverse Geocoding v2 (Admin Places, House-Number Addresses, POIs, Natural Earth Offshore Fallback)
-- Single spatial extension family: earthdistance / cube with schema-qualified IMMUTABLE ll_to_earth_public

CREATE TABLE geo_datasets (
    name TEXT PRIMARY KEY,
    version TEXT NOT NULL,
    license TEXT NOT NULL,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    record_count BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE geo_admin_places (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    alternate_names TEXT NULL,
    country_code CHAR(2) NOT NULL,
    country_name TEXT NULL,
    admin1_code TEXT NULL,
    admin1_name TEXT NULL,
    admin2_code TEXT NULL,
    admin2_name TEXT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    population INTEGER NOT NULL DEFAULT 0,
    modification_date DATE NOT NULL DEFAULT CURRENT_DATE
);

CREATE INDEX idx_geo_admin_places_earth ON geo_admin_places USING gist (public.ll_to_earth_public(latitude, longitude));
CREATE INDEX idx_geo_admin_places_name_trgm ON geo_admin_places USING gin (public.f_unaccent(name) gin_trgm_ops);
CREATE INDEX idx_geo_admin_places_alt_trgm ON geo_admin_places USING gin (public.f_unaccent(COALESCE(alternate_names, '')) gin_trgm_ops);
CREATE INDEX idx_geo_admin_places_admin1_trgm ON geo_admin_places USING gin (public.f_unaccent(COALESCE(admin1_name, '')) gin_trgm_ops);
CREATE INDEX idx_geo_admin_places_admin2_trgm ON geo_admin_places USING gin (public.f_unaccent(COALESCE(admin2_name, '')) gin_trgm_ops);

-- House-number / street-level address index (regional/planet OSM or Pelias extracts stored on-disk in Postgres)
CREATE TABLE geo_addresses (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    house_number TEXT NULL,
    street TEXT NOT NULL,
    neighbourhood TEXT NULL,
    city TEXT NULL,
    postcode TEXT NULL,
    admin1_name TEXT NULL,
    country_code CHAR(2) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    source TEXT NOT NULL DEFAULT 'osm'
);

CREATE INDEX idx_geo_addresses_earth ON geo_addresses USING gist (public.ll_to_earth_public(latitude, longitude));
CREATE INDEX idx_geo_addresses_city_street ON geo_addresses (country_code, city, street);

-- Points of Interest (POIs) with spatial index and category/importance ranking
CREATE TABLE geo_pois (
    id UUID PRIMARY KEY DEFAULT public.immich_uuid_v7(),
    name TEXT NOT NULL,
    alternate_names TEXT NULL,
    category TEXT NOT NULL,
    subcategory TEXT NULL,
    brand TEXT NULL,
    house_number TEXT NULL,
    street TEXT NULL,
    city TEXT NULL,
    country_code CHAR(2) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    radius_m REAL NOT NULL DEFAULT 50.0,
    importance REAL NOT NULL DEFAULT 0.5,
    source TEXT NOT NULL DEFAULT 'osm'
);

CREATE INDEX idx_geo_pois_earth ON geo_pois USING gist (public.ll_to_earth_public(latitude, longitude));
CREATE INDEX idx_geo_pois_name_trgm ON geo_pois USING gin (public.f_unaccent(name) gin_trgm_ops);
CREATE INDEX idx_geo_pois_category ON geo_pois (category);

-- Natural Earth country bounding boxes / polygons fallback for offshore or sparse coordinates
CREATE TABLE naturalearth_countries (
    id SERIAL PRIMARY KEY,
    admin_name TEXT NOT NULL,
    iso_a2 CHAR(2) NOT NULL,
    min_lat DOUBLE PRECISION NOT NULL,
    max_lat DOUBLE PRECISION NOT NULL,
    min_lon DOUBLE PRECISION NOT NULL,
    max_lon DOUBLE PRECISION NOT NULL,
    centroid_lat DOUBLE PRECISION NOT NULL,
    centroid_lon DOUBLE PRECISION NOT NULL,
    geojson JSONB NULL
);

CREATE INDEX idx_naturalearth_bbox ON naturalearth_countries (min_lat, max_lat, min_lon, max_lon);

-- Resolved Reverse Geocoding v2 location per asset (POI gated behind show_exif in API responses)
CREATE TABLE asset_locations (
    asset_id UUID PRIMARY KEY REFERENCES assets(id) ON UPDATE CASCADE ON DELETE CASCADE,
    formatted_address TEXT NULL,
    house_number TEXT NULL,
    street TEXT NULL,
    neighbourhood TEXT NULL,
    city TEXT NULL,
    state TEXT NULL,
    postcode TEXT NULL,
    country TEXT NULL,
    country_code CHAR(2) NULL,
    poi_id UUID NULL REFERENCES geo_pois(id) ON DELETE SET NULL,
    poi_name TEXT NULL,
    poi_category TEXT NULL,
    confidence REAL NOT NULL DEFAULT 0.0,
    dataset_version TEXT NULL,
    resolved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX idx_asset_locations_poi ON asset_locations (poi_id) WHERE poi_id IS NOT NULL;
CREATE INDEX idx_asset_locations_city ON asset_locations (city) WHERE city IS NOT NULL;
