use chrono::{Duration, TimeZone, Utc};
use immich_config::{AppConfig, ConfigHandle, SystemConfigDto};
use immich_core::{
    AlbumId, AssetId, AssetStatus, AssetType, AssetVisibility, GeoResolver, Principal, SharedLinkCtx,
    SharedLinkId, SharedLinkType,
};
use immich_geo::{
    redact_for_principal, GeoBoundingBox, GeoDatasetImporter, GeoNamesLookups, MapMarkersQuery,
    MapService, PlaceSource, ReverseGeocoderV2, DATASET_GEONAMES, DATASET_NATURALEARTH,
    DATASET_OSM_ADDRESSES, DATASET_OSM_POIS, LICENSE_GEONAMES, LICENSE_NATURALEARTH, LICENSE_OSM,
};
use immich_testkit::{
    create_album, create_asset, create_partner, create_user, explain_sql, TestDb,
};
use sqlx::Row;
use std::io::Cursor;
use tokio::io::BufReader;

fn sample_geonames_tsv() -> &'static str {
    concat!(
        "# geonameid\tname\tasciiname\talternatenames\tlat\tlon\tfclass\tfcode\tcc\tcc2\tadmin1\tadmin2\tadmin3\tadmin4\tpop\telev\tdem\ttz\tmod\n",
        "3143244\tOslo\tOslo\tChristiania,Kristiania,Osló\t59.91273\t10.74609\tP\tPPLC\tNO\t\t12\t0301\t\t\t693494\t\t23\tEurope/Oslo\t2024-05-01\n",
        "3161732\tBergen\tBergen\tBjørgvin\t60.39299\t5.32415\tP\tPPLA\tNO\t\t46\t4601\t\t\t285911\t\t14\tEurope/Oslo\t2024-05-01\n",
        "2988507\tParis\tParis\tLutetia,Paname,París\t48.85341\t2.34880\tP\tPPLC\tFR\t\t11\t75\t\t\t2138551\t\t42\tEurope/Paris\t2024-06-15\n"
    )
}

fn sample_osm_addresses_ndjson() -> &'static str {
    concat!(
        r#"{"house_number":"10","street":"Karl Johans gate","neighbourhood":"Sentrum","city":"Oslo","postcode":"0154","admin1_name":"Oslo","country_code":"NO","lat":59.91300,"lon":10.74650}"#,
        "\n",
        r#"{"house_number":"172","street":"Boulevard Saint-Germain","neighbourhood":"Saint-Germain-des-Prés","city":"Paris","postcode":"75006","admin1_name":"Île-de-France","country_code":"FR","lat":48.85403,"lon":2.33260}"#,
        "\n",
        r#"{"house_number":"","street":"","country_code":"NO","lat":59.9,"lon":10.7}"#,
        "\n"
    )
}

fn sample_pois_ndjson() -> &'static str {
    concat!(
        r#"{"name":"Oslo Opera House","category":"arts_centre","subcategory":"opera_house","brand":null,"street":"Kirsten Flagstads plass","house_number":"1","city":"Oslo","lat":59.90750,"lon":10.75300,"radius_m":200.0,"importance":0.95,"country_code":"NO"}"#,
        "\n",
        r#"{"name":"Corner Kiosk","category":"shop","subcategory":"convenience","lat":59.91298,"lon":10.74648,"radius_m":50.0,"importance":0.20,"country_code":"NO"}"#,
        "\n",
        r#"{"name":"Stortinget","category":"government","subcategory":"parliament","lat":59.91315,"lon":10.74620,"radius_m":150.0,"importance":0.90,"country_code":"NO"}"#,
        "\n",
        r#"{"name":"Café de Flore","category":"cafe","subcategory":"coffee_shop","city":"Paris","lat":48.85402,"lon":2.33265,"radius_m":80.0,"importance":0.85,"country_code":"FR"}"#,
        "\n",
        r#"{"name":"Vigeland Sculpture Park","category":"park","subcategory":"sculpture_park","city":"Oslo","lat":59.92700,"lon":10.70000,"radius_m":500.0,"importance":0.88,"country_code":"NO"}"#,
        "\n"
    )
}

fn sample_naturalearth_json() -> &'static str {
    r#"[
        {
            "admin_name": "Norway",
            "iso_a2": "NO",
            "min_lat": 57.9,
            "max_lat": 71.2,
            "min_lon": 3.0,
            "max_lon": 31.1
        },
        {
            "admin_name": "France",
            "iso_a2": "FR",
            "bbox": [-5.14, 41.33, 9.56, 51.09]
        }
    ]"#
}

async fn import_all_sample_datasets(db: &immich_db::Db) {
    let importer = GeoDatasetImporter::new(db.clone()).with_batch_size(2);

    let lookups = GeoNamesLookups::default()
        .with_country("NO", "Norway")
        .with_country("FR", "France")
        .with_admin1("NO.12", "Oslo")
        .with_admin1("NO.46", "Vestland")
        .with_admin1("FR.11", "Île-de-France");

    let geo_stats = importer
        .import_geonames_tsv_with_lookups(
            BufReader::new(Cursor::new(sample_geonames_tsv().as_bytes())),
            "2026.12",
            &lookups,
        )
        .await
        .expect("import geonames");
    assert_eq!(geo_stats.records_imported, 3);
    assert_eq!(geo_stats.records_skipped, 0);
    assert_eq!(geo_stats.license, LICENSE_GEONAMES);

    let addr_stats = importer
        .import_osm_addresses_ndjson(
            BufReader::new(Cursor::new(sample_osm_addresses_ndjson().as_bytes())),
            "2026-12-01",
        )
        .await
        .expect("import addresses");
    assert_eq!(addr_stats.records_imported, 2);
    assert_eq!(addr_stats.records_skipped, 1);
    assert_eq!(addr_stats.license, LICENSE_OSM);

    let poi_stats = importer
        .import_pois_ndjson(
            BufReader::new(Cursor::new(sample_pois_ndjson().as_bytes())),
            "2026-12-01",
        )
        .await
        .expect("import pois");
    assert_eq!(poi_stats.records_imported, 5);
    assert_eq!(poi_stats.license, LICENSE_OSM);

    let ne_stats = importer
        .import_naturalearth_countries_json(
            BufReader::new(Cursor::new(sample_naturalearth_json().as_bytes())),
            "5.1.1",
        )
        .await
        .expect("import naturalearth");
    assert_eq!(ne_stats.records_imported, 2);
    assert_eq!(ne_stats.license, LICENSE_NATURALEARTH);
}

#[tokio::test]
async fn importer_tracks_provenance_and_is_idempotent() {
    let tdb = TestDb::new().await;
    import_all_sample_datasets(&tdb.db).await;

    let importer = GeoDatasetImporter::new(tdb.db.clone());
    let datasets = importer.list_datasets().await.expect("list datasets");
    assert_eq!(datasets.len(), 4);

    let gn = importer.get_dataset(DATASET_GEONAMES).await.unwrap().unwrap();
    assert_eq!(gn.version, "2026.12");
    assert_eq!(gn.license, LICENSE_GEONAMES);
    assert_eq!(gn.record_count, 3);

    let addr = importer.get_dataset(DATASET_OSM_ADDRESSES).await.unwrap().unwrap();
    assert_eq!(addr.license, LICENSE_OSM);
    assert_eq!(addr.record_count, 2);

    let poi = importer.get_dataset(DATASET_OSM_POIS).await.unwrap().unwrap();
    assert_eq!(poi.license, LICENSE_OSM);
    assert_eq!(poi.record_count, 5);

    let ne = importer.get_dataset(DATASET_NATURALEARTH).await.unwrap().unwrap();
    assert_eq!(ne.license, LICENSE_NATURALEARTH);
    assert_eq!(ne.record_count, 2);

    // Re-importing the exact same datasets must not duplicate rows
    import_all_sample_datasets(&tdb.db).await;
    let datasets_after = importer.list_datasets().await.expect("list datasets again");
    assert_eq!(datasets_after.iter().find(|d| d.name == DATASET_GEONAMES).unwrap().record_count, 3);
    assert_eq!(datasets_after.iter().find(|d| d.name == DATASET_OSM_ADDRESSES).unwrap().record_count, 2);
    assert_eq!(datasets_after.iter().find(|d| d.name == DATASET_OSM_POIS).unwrap().record_count, 5);
    assert_eq!(datasets_after.iter().find(|d| d.name == DATASET_NATURALEARTH).unwrap().record_count, 2);

    tdb.cleanup().await;
}

#[tokio::test]
async fn reverse_geocoding_v2_address_poi_ranking_offshore_and_redaction() {
    let tdb = TestDb::new().await;
    import_all_sample_datasets(&tdb.db).await;

    // 1. Lazy load RTree + resolve address + ranked POI + admin hierarchy
    let geocoder = ReverseGeocoderV2::new(tdb.db.clone());
    // Point ~5m from Corner Kiosk (importance 0.20) and ~25m from Stortinget (importance 0.90)
    // Kiosk score: 0.20 / (1 + ~5/50) ~= 0.18
    // Stortinget score: 0.90 / (1 + ~25/50) ~= 0.60 -> Stortinget wins!
    let res = geocoder
        .reverse_geocode(59.91301, 10.74645)
        .await
        .expect("reverse_geocode")
        .expect("should resolve");

    assert_eq!(res.house_number.as_deref(), Some("10"));
    assert_eq!(res.street.as_deref(), Some("Karl Johans gate"));
    assert_eq!(res.neighbourhood.as_deref(), Some("Sentrum"));
    assert_eq!(res.postcode.as_deref(), Some("0154"));
    assert_eq!(res.city.as_deref(), Some("Oslo"));
    assert_eq!(res.state.as_deref(), Some("Oslo"));
    assert_eq!(res.country.as_deref(), Some("Norway"));
    assert_eq!(res.country_code.as_deref(), Some("NO"));
    assert_eq!(res.poi_name.as_deref(), Some("Stortinget"));
    assert_eq!(res.poi_category.as_deref(), Some("government"));
    assert!(res.poi_id.is_some());
    assert!(res.confidence >= 0.95);
    assert!(res.dataset_version.is_some());
    assert_eq!(geocoder.admin_index_len().await, 3);

    // 2. Large-radius POI (500m radius, ~350m from center) should still match
    let park = geocoder
        .reverse_geocode(59.92700, 10.70600)
        .await
        .expect("park lookup")
        .expect("should match park");
    assert_eq!(park.poi_name.as_deref(), Some("Vigeland Sculpture Park"));

    // 3. Offshore fallback against naturalearth_countries when > 50km from any admin place
    // North Sea coordinate (~150km off Norwegian coast, inside NO bbox [57.9..71.2, 3.0..31.1], >50km from Bergen)
    let offshore = geocoder
        .reverse_geocode(61.5000, 3.5000)
        .await
        .expect("offshore lookup")
        .expect("should hit naturalearth fallback");
    assert_eq!(offshore.country.as_deref(), Some("Norway"));
    assert_eq!(offshore.country_code.as_deref(), Some("NO"));
    assert_eq!(offshore.city, None);
    assert_eq!(offshore.street, None);
    assert_eq!(offshore.poi_name, None);
    assert!(offshore.confidence < 0.5);

    // 4. Mid-ocean point outside all bboxes -> None
    let pacific = geocoder
        .reverse_geocode(0.0, -150.0)
        .await
        .expect("pacific lookup");
    assert!(pacific.is_none());

    // 5. Explicit reload_admin_index picks up newly added admin places
    sqlx::query(
        "INSERT INTO geo_admin_places (id, name, country_code, country_name, latitude, longitude, population)
         VALUES (9999999, 'Svalbard', 'NO', 'Norway', 78.2232, 15.6267, 2500)",
    )
    .execute(tdb.pool())
    .await
    .unwrap();
    let reloaded = geocoder.reload_admin_index().await.expect("reload");
    assert_eq!(reloaded, 4);
    let svalbard = geocoder
        .reverse_geocode(78.2230, 15.6260)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(svalbard.city.as_deref(), Some("Svalbard"));

    // 6. Redaction helper: strip POI & street/house details when !principal.show_exif()
    let user = create_user(&tdb.db, "geo-redact@example.com", "pw", false, None).await;
    let now = Utc::now();
    let owner_principal = user.principal(false, now);
    let unredacted = redact_for_principal(res.clone(), &owner_principal);
    assert_eq!(unredacted.poi_name.as_deref(), Some("Stortinget"));
    assert_eq!(unredacted.house_number.as_deref(), Some("10"));
    assert_eq!(unredacted.street.as_deref(), Some("Karl Johans gate"));

    let shared_no_exif = Principal {
        user_id: user.id,
        cluster_group_id: user.cluster_group_id,
        is_admin: false,
        is_service_principal: false,
        session: None,
        api_key: None,
        shared_link: Some(SharedLinkCtx {
            id: SharedLinkId::new(),
            owner_id: user.id,
            link_type: SharedLinkType::Album,
            album_id: Some(AlbumId::new()),
            smart_album_id: None,
            memory_id: None,
            allow_upload: false,
            allow_download: true,
            show_exif: false,
            show_people: false,
        }),
    };
    let redacted = redact_for_principal(res, &shared_no_exif);
    assert_eq!(redacted.poi_id, None);
    assert_eq!(redacted.poi_name, None);
    assert_eq!(redacted.poi_category, None);
    assert_eq!(redacted.house_number, None);
    assert_eq!(redacted.street, None);
    assert_eq!(redacted.neighbourhood, None);
    assert_eq!(redacted.postcode, None);
    assert_eq!(redacted.city.as_deref(), Some("Oslo"));
    assert_eq!(redacted.country.as_deref(), Some("Norway"));
    assert_eq!(redacted.formatted_address.as_deref(), Some("Oslo, Norway"));

    // 7. Verify spatial query plan uses earthdistance without error
    let plan = explain_sql(
        &tdb.db,
        "SELECT id FROM geo_addresses WHERE public.ll_to_earth_public(latitude, longitude) <@ public.earth_box(public.ll_to_earth_public(59.913, 10.746), 75.0)",
    )
    .await;
    assert!(!plan.is_empty());

    tdb.cleanup().await;
}

#[tokio::test]
async fn resolve_and_persist_respects_locked_exif_properties() {
    let tdb = TestDb::new().await;
    import_all_sample_datasets(&tdb.db).await;

    let user = create_user(&tdb.db, "geo-persist@example.com", "pw", false, None).await;
    let asset_id = create_asset(&tdb.db, user.id, "paris.jpg", AssetVisibility::Timeline).await;

    // User manually locked 'city' and 'country' in asset_exif; 'state' is unlocked.
    sqlx::query(
        "UPDATE asset_exif
         SET city = 'Locked City',
             state = 'Old State',
             country = 'Locked Country',
             locked_properties = ARRAY['city', 'country']::text[]
         WHERE asset_id = $1",
    )
    .bind(asset_id.into_inner())
    .execute(tdb.pool())
    .await
    .unwrap();

    let geocoder = ReverseGeocoderV2::new(tdb.db.clone());
    let resolved = geocoder
        .resolve_and_persist_asset_location(asset_id, 48.85403, 2.33262)
        .await
        .expect("resolve and persist")
        .expect("should resolve Paris");

    assert_eq!(resolved.city.as_deref(), Some("Paris"));
    assert_eq!(resolved.poi_name.as_deref(), Some("Café de Flore"));

    // asset_locations holds the full resolved data
    let stored_loc = geocoder
        .get_asset_location(asset_id)
        .await
        .unwrap()
        .expect("asset_locations row");
    assert_eq!(stored_loc.city.as_deref(), Some("Paris"));
    assert_eq!(stored_loc.state.as_deref(), Some("Île-de-France"));
    assert_eq!(stored_loc.country.as_deref(), Some("France"));
    assert_eq!(stored_loc.house_number.as_deref(), Some("172"));
    assert_eq!(stored_loc.street.as_deref(), Some("Boulevard Saint-Germain"));
    assert_eq!(stored_loc.poi_name.as_deref(), Some("Café de Flore"));

    // asset_exif MUST preserve locked 'city' and 'country', while updating unlocked 'state'
    let exif_row = sqlx::query("SELECT city, state, country FROM asset_exif WHERE asset_id = $1")
        .bind(asset_id.into_inner())
        .fetch_one(tdb.pool())
        .await
        .unwrap();
    let city: Option<String> = exif_row.get("city");
    let state: Option<String> = exif_row.get("state");
    let country: Option<String> = exif_row.get("country");

    assert_eq!(city.as_deref(), Some("Locked City"));
    assert_eq!(state.as_deref(), Some("Île-de-France"));
    assert_eq!(country.as_deref(), Some("Locked Country"));

    tdb.cleanup().await;
}

async fn set_asset_geo_and_meta(
    db: &immich_db::Db,
    asset_id: AssetId,
    lat: f64,
    lon: f64,
    city: &str,
    is_favorite: bool,
    created_at: chrono::DateTime<Utc>,
) {
    sqlx::query(
        "UPDATE assets SET is_favorite = $2, file_created_at = $3, local_date_time = $3 WHERE id = $1",
    )
    .bind(asset_id.into_inner())
    .bind(is_favorite)
    .bind(created_at)
    .execute(db.pool())
    .await
    .unwrap();

    sqlx::query(
        "UPDATE asset_exif SET latitude = $2, longitude = $3, city = $4 WHERE asset_id = $1",
    )
    .bind(asset_id.into_inner())
    .bind(lat)
    .bind(lon)
    .bind(city)
    .execute(db.pool())
    .await
    .unwrap();
}

async fn insert_asset_with_status(
    db: &immich_db::Db,
    owner_id: immich_core::UserId,
    name: &str,
    status: AssetStatus,
    visibility: AssetVisibility,
    lat: f64,
    lon: f64,
) -> AssetId {
    let aid = AssetId::new();
    let mut checksum = vec![0u8; 20];
    checksum[..16].copy_from_slice(aid.into_inner().as_bytes());

    sqlx::query(
        "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, file_size_in_bytes)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 512)",
    )
    .bind(aid.into_inner())
    .bind(owner_id.into_inner())
    .bind(AssetType::Image.as_str())
    .bind(status.as_str())
    .bind(visibility.as_str())
    .bind(format!("upload/{owner_id}/{name}"))
    .bind(name)
    .bind(checksum)
    .execute(db.pool())
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO asset_exif (asset_id, latitude, longitude, city) VALUES ($1, $2, $3, 'Oslo')",
    )
    .bind(aid.into_inner())
    .bind(lat)
    .bind(lon)
    .execute(db.pool())
    .await
    .unwrap();

    aid
}

#[tokio::test]
async fn map_markers_clusters_and_place_search() {
    let tdb = TestDb::new().await;
    import_all_sample_datasets(&tdb.db).await;

    let alice = create_user(&tdb.db, "alice-geo@example.com", "pw", false, None).await;
    let bob = create_user(&tdb.db, "bob-geo@example.com", "pw", false, None).await;
    create_partner(&tdb.db, bob.id, alice.id, true).await;

    let t0 = Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0).unwrap();

    // Alice's valid assets: 2 in Oslo, 1 archived in Paris
    let a_oslo1 = create_asset(&tdb.db, alice.id, "oslo1.jpg", AssetVisibility::Timeline).await;
    set_asset_geo_and_meta(&tdb.db, a_oslo1, 59.9130, 10.7460, "Oslo", true, t0).await;

    let a_oslo2 = create_asset(&tdb.db, alice.id, "oslo2.jpg", AssetVisibility::Timeline).await;
    set_asset_geo_and_meta(
        &tdb.db,
        a_oslo2,
        59.9140,
        10.7470,
        "Oslo",
        false,
        t0 + Duration::hours(2),
    )
    .await;

    let a_paris = create_asset(&tdb.db, alice.id, "paris.jpg", AssetVisibility::Archive).await;
    set_asset_geo_and_meta(
        &tdb.db,
        a_paris,
        48.8540,
        2.3326,
        "Paris",
        false,
        t0 + Duration::days(5),
    )
    .await;

    // Excluded assets: locked, trashed, deleted, partial, hidden
    let a_locked = create_asset(&tdb.db, alice.id, "locked.jpg", AssetVisibility::Locked).await;
    set_asset_geo_and_meta(&tdb.db, a_locked, 59.9135, 10.7465, "Oslo", true, t0).await;

    let a_hidden = create_asset(&tdb.db, alice.id, "hidden.jpg", AssetVisibility::Hidden).await;
    set_asset_geo_and_meta(&tdb.db, a_hidden, 59.9136, 10.7466, "Oslo", false, t0).await;

    let a_trashed = insert_asset_with_status(
        &tdb.db,
        alice.id,
        "trashed.jpg",
        AssetStatus::Trashed,
        AssetVisibility::Timeline,
        59.9137,
        10.7467,
    )
    .await;
    let a_deleted = insert_asset_with_status(
        &tdb.db,
        alice.id,
        "deleted.jpg",
        AssetStatus::Deleted,
        AssetVisibility::Timeline,
        59.9138,
        10.7468,
    )
    .await;
    let a_partial = insert_asset_with_status(
        &tdb.db,
        alice.id,
        "partial.jpg",
        AssetStatus::Partial,
        AssetVisibility::Timeline,
        59.9139,
        10.7469,
    )
    .await;

    // Bob's partner asset in Bergen
    let b_bergen = create_asset(&tdb.db, bob.id, "bergen.jpg", AssetVisibility::Timeline).await;
    set_asset_geo_and_meta(&tdb.db, b_bergen, 60.3930, 5.3240, "Bergen", false, t0).await;

    let map = MapService::new(tdb.db.clone());
    // Even with elevated=true, map markers must strictly exclude locked/trashed/deleted/partial
    let alice_elevated = alice.principal(true, Utc::now());

    let markers = map
        .get_map_markers(&alice_elevated, &MapMarkersQuery::default())
        .await
        .expect("get_map_markers");
    let marker_ids: Vec<AssetId> = markers.iter().map(|m| m.id).collect();
    assert_eq!(marker_ids.len(), 3);
    assert!(marker_ids.contains(&a_oslo1));
    assert!(marker_ids.contains(&a_oslo2));
    assert!(marker_ids.contains(&a_paris));
    assert!(!marker_ids.contains(&a_locked));
    assert!(!marker_ids.contains(&a_hidden));
    assert!(!marker_ids.contains(&a_trashed));
    assert!(!marker_ids.contains(&a_deleted));
    assert!(!marker_ids.contains(&a_partial));
    assert!(!marker_ids.contains(&b_bergen));

    // withPartners = true includes Bob's asset
    let with_partners = map
        .get_map_markers(
            &alice_elevated,
            &MapMarkersQuery {
                with_partners: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(with_partners.len(), 4);
    assert!(with_partners.iter().any(|m| m.id == b_bergen));

    // isFavorite + isArchived + date range + bbox filters
    let favs = map
        .get_map_markers(
            &alice_elevated,
            &MapMarkersQuery {
                is_favorite: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(favs.len(), 1);
    assert_eq!(favs[0].id, a_oslo1);

    let archived = map
        .get_map_markers(
            &alice_elevated,
            &MapMarkersQuery {
                is_archived: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(archived.len(), 1);
    assert_eq!(archived[0].id, a_paris);

    let oslo_bbox = GeoBoundingBox {
        min_lat: 59.0,
        max_lat: 60.1,
        min_lon: 10.0,
        max_lon: 11.5,
    };
    let oslo_only = map
        .get_map_markers(
            &alice_elevated,
            &MapMarkersQuery {
                bbox: Some(oslo_bbox),
                file_created_after: Some(t0 + Duration::hours(1)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(oslo_only.len(), 1);
    assert_eq!(oslo_only[0].id, a_oslo2);

    // Album confinement check: unauthorized album returns 404
    let bob_album = create_album(&tdb.db, bob.id, "Bob Private Album").await;
    let err = map
        .get_map_markers(
            &alice_elevated,
            &MapMarkersQuery {
                album_id: Some(bob_album),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), 404);

    // Clustering: zoom 5 clusters the 2 Oslo points together and separates Paris
    let clusters_z5 = map
        .get_map_clusters(&alice_elevated, 5, None)
        .await
        .expect("clusters z5");
    assert_eq!(clusters_z5.len(), 2);
    let oslo_cluster = clusters_z5.iter().find(|c| c.count == 2).expect("oslo cluster of 2");
    assert_eq!(oslo_cluster.representative_asset_id, a_oslo2); // most recent
    assert!(!oslo_cluster.geohash.is_empty());

    // Zoom 18 splits the 2 Oslo points (~120m apart) into separate clusters
    let clusters_z18 = map
        .get_map_clusters(&alice_elevated, 18, Some(oslo_bbox))
        .await
        .expect("clusters z18");
    assert_eq!(clusters_z18.len(), 2);
    assert!(clusters_z18.iter().all(|c| c.count == 1));

    // Trigram place search using public.f_unaccent across geo_admin_places + geo_pois
    let cafe_hits = map.search_places("Cafe de Flore", 10).await.expect("search cafe");
    assert!(!cafe_hits.is_empty());
    assert_eq!(cafe_hits[0].source, PlaceSource::Poi);
    assert_eq!(cafe_hits[0].name, "Café de Flore");

    let oslo_hits = map.search_places("Oslow", 10).await.expect("fuzzy oslo");
    assert!(oslo_hits
        .iter()
        .any(|p| p.source == PlaceSource::AdminPlace && p.name == "Oslo"));

    let alt_hits = map.search_places("Christiania", 10).await.expect("alt name");
    assert!(alt_hits
        .iter()
        .any(|p| p.source == PlaceSource::AdminPlace && p.name == "Oslo"));

    let empty_hits = map.search_places("   ", 10).await.expect("empty query");
    assert!(empty_hits.is_empty());

    // Shared link album confinement & show_exif gating on MapService
    let alice_album = create_album(&tdb.db, alice.id, "Oslo Album").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(alice_album.into_inner())
        .bind(a_oslo1.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    let link_show_exif = Principal {
        user_id: alice.id,
        cluster_group_id: alice.cluster_group_id,
        is_admin: false,
        is_service_principal: false,
        session: None,
        api_key: None,
        shared_link: Some(SharedLinkCtx {
            id: SharedLinkId::new(),
            owner_id: alice.id,
            link_type: SharedLinkType::Album,
            album_id: Some(alice_album),
            smart_album_id: None,
            memory_id: None,
            allow_upload: false,
            allow_download: true,
            show_exif: true,
            show_people: false,
        }),
    };
    let shared_markers = map
        .get_map_markers(&link_show_exif, &MapMarkersQuery::default())
        .await
        .expect("shared link markers");
    assert_eq!(shared_markers.len(), 1);
    assert_eq!(shared_markers[0].id, a_oslo1);

    let mut link_no_exif = link_show_exif.clone();
    link_no_exif.shared_link.as_mut().unwrap().show_exif = false;
    let hidden_markers = map
        .get_map_markers(&link_no_exif, &MapMarkersQuery::default())
        .await
        .expect("shared link no exif markers");
    assert!(hidden_markers.is_empty());

    tdb.cleanup().await;
}

#[tokio::test]
async fn geocoder_config_flags_and_naturalearth_geojson() {
    let tdb = TestDb::new().await;
    let importer = GeoDatasetImporter::new(tdb.db.clone());

    let geojson_fc = r#"{
        "type": "FeatureCollection",
        "features": [{
            "type": "Feature",
            "properties": { "ADMIN": "Iceland", "ISO_A2": "IS" },
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-24.5, 63.3], [-13.5, 63.3], [-13.5, 66.6], [-24.5, 66.6], [-24.5, 63.3]]]
            }
        }]
    }"#;
    let stats = importer
        .import_naturalearth_countries_json(
            BufReader::new(Cursor::new(geojson_fc.as_bytes())),
            "5.1.1-fc",
        )
        .await
        .expect("import GeoJSON FeatureCollection");
    assert_eq!(stats.records_imported, 1);

    let mut sys_cfg = SystemConfigDto::default();
    sys_cfg.reverse_geocoding.enabled = false;
    let cfg = ConfigHandle::new(AppConfig::default(), sys_cfg);
    let geocoder = ReverseGeocoderV2::with_config(tdb.db.clone(), cfg.clone());

    assert!(geocoder.reverse_geocode(64.9, -18.5).await.unwrap().is_none());

    let mut enabled_cfg = cfg.system().await;
    enabled_cfg.reverse_geocoding.enabled = true;
    cfg.update_system(enabled_cfg).await;

    let res = geocoder
        .reverse_geocode(64.9, -18.5)
        .await
        .unwrap()
        .expect("should hit Iceland GeoJSON bbox");
    assert_eq!(res.country.as_deref(), Some("Iceland"));
    assert_eq!(res.country_code.as_deref(), Some("IS"));

    tdb.cleanup().await;
}
