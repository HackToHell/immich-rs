use bytes::Bytes;
use chrono::{Duration as ChronoDuration, TimeZone, Utc};
use image::{DynamicImage, ImageFormat, Rgb, RgbImage};
use immich_core::{
    ApiError, AssetStatus, AssetType, AssetVisibility, TimeoutPolicy, TranscodeHwAccel,
    VideoCodec,
};
use immich_media::{
    CompositeMetadataExtractor, EditOperation, ExiftoolSubprocessExtractor, ExtractedMetadata,
    HlsPrincipal, HlsSegmentKind, ImageDecoder, MetadataExtractor, MirrorAxis, OutputImageFormat,
    ResizeAlgorithm, RustImageDecoder, ThumbnailConfig, TranscodeLimiter, TranscodeOptions,
    XmpData, apply_edits, build_ffmpeg_transcode_args, cleanup_expired_hls_sessions,
    compute_dhash64, compute_variant_ladder, create_hls_session, delete_asset_edits,
    detect_motion_photo_offset, dhash_hamming_distance, extract_motion_photo_mp4,
    find_ffmpeg_binary, generate_hls_segment, generate_master_playlist, generate_media_playlist,
    get_asset_edits, get_hls_session, get_hls_variant_segments, harden_ffmpeg_input,
    pair_live_photo_by_cid, parse_ffprobe_json, persist_asset_exif, persist_video_probe,
    probe_video, read_xmp_sidecar, revoke_hls_session, save_asset_edits, sidecar_path_for,
    transcode_video, validate_demuxer_name, validate_segment_filename, write_xmp_sidecar,
};
use immich_testkit::{TestDb, create_album, create_album_shared_link, create_asset, create_user};
use sqlx::Row;
use std::io::Cursor;
use std::path::PathBuf;
use std::process::Stdio;
use tokio::process::Command;
use uuid::Uuid;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("{prefix}_{}", Uuid::now_v7().simple()));
        std::fs::create_dir_all(&p).expect("create temp dir");
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Generate a rich non-uniform RGB image (horizontal gradient + color bands) for perceptual hashing.
fn generate_gradient_image(w: u32, h: u32) -> DynamicImage {
    let mut img = RgbImage::new(w, h);
    for y in 0..h {
        for x in 0..w {
            let r = ((x as f32 / w.max(1) as f32) * 255.0) as u8;
            let g = (((x as f32 * 0.5 + y as f32 * 0.5) / (w + h).max(1) as f32) * 255.0) as u8;
            let b = ((y as f32 / h.max(1) as f32) * 200.0) as u8;
            img.put_pixel(x, y, Rgb([r, g, b]));
        }
    }
    DynamicImage::ImageRgb8(img)
}

/// Generate a structurally distinct image (inverted horizontal gradient + checkerboard).
fn generate_distinct_image(w: u32, h: u32) -> DynamicImage {
    let mut img = RgbImage::new(w, h);
    for y in 0..h {
        for x in 0..w {
            let checker = ((x / 16) + (y / 16)) % 2 == 0;
            let inv_r = (255.0 - (x as f32 / w.max(1) as f32) * 255.0) as u8;
            let val = if checker { 240 } else { 15 };
            img.put_pixel(x, y, Rgb([inv_r, val, 255 - val]));
        }
    }
    DynamicImage::ImageRgb8(img)
}

fn encode_png_bytes(img: &DynamicImage) -> Bytes {
    let mut buf = Vec::new();
    img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
        .expect("encode png");
    Bytes::from(buf)
}

fn encode_jpeg_bytes(img: &DynamicImage) -> Vec<u8> {
    let mut buf = Vec::new();
    img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Jpeg)
        .expect("encode jpeg");
    buf
}

#[tokio::test]
async fn image_decode_resize_thumbhash_and_dhash_similarity() {
    let decoder = RustImageDecoder;
    let img_a = generate_gradient_image(800, 600);
    let png_a = encode_png_bytes(&img_a);

    let cfg = ThumbnailConfig {
        thumbnail_size: 250,
        preview_size: 640,
        fullsize_size: 800,
        generate_fullsize: true,
        format: OutputImageFormat::Webp,
        algorithm: ResizeAlgorithm::Lanczos3,
    };

    let thumbs = decoder
        .generate_thumbnails(png_a.clone(), None, &cfg)
        .await
        .expect("generate thumbnails");

    assert_eq!(thumbs.width, 800);
    assert_eq!(thumbs.height, 600);
    assert!(!thumbs.thumbhash.is_empty(), "thumbhash must be non-empty");
    assert!(!thumbs.thumbnail.is_empty());
    assert!(!thumbs.preview.is_empty());
    assert!(thumbs.fullsize.is_some());

    // Decode generated preview WebP and verify dimensions & dHash similarity
    let decoded_thumb = decoder
        .decode(thumbs.thumbnail, None)
        .await
        .expect("decode thumbnail webp");
    assert_eq!(decoded_thumb.width, 250);
    assert_eq!(decoded_thumb.height, 188);

    let decoded_preview = decoder
        .decode(thumbs.preview, None)
        .await
        .expect("decode preview webp");
    assert_eq!(decoded_preview.width, 640);
    assert_eq!(decoded_preview.height, 480);

    // Identical/resized image must have Hamming distance <= 4
    let dhash_preview = compute_dhash64(&decoded_preview.image).expect("preview dhash");
    let same_dist = dhash_hamming_distance(thumbs.dhash64, dhash_preview);
    assert!(
        same_dist <= 4,
        "expected resized image Hamming distance <= 4, got {same_dist}"
    );

    // CatmullRom resize path
    let catmull = decoder
        .resize(
            &img_a,
            320,
            ResizeAlgorithm::CatmullRom,
            OutputImageFormat::Jpeg { quality: 85 },
        )
        .await
        .expect("catmullrom resize");
    let decoded_cat = decoder.decode(catmull, None).await.expect("decode jpeg");
    assert_eq!(decoded_cat.width, 320);

    // Distinct image must have Hamming distance > 15
    let img_b = generate_distinct_image(800, 600);
    let dhash_b = compute_dhash64(&img_b).expect("distinct dhash");
    let diff_dist = dhash_hamming_distance(thumbs.dhash64, dhash_b);
    assert!(
        diff_dist > 15,
        "expected distinct image Hamming distance > 15, got {diff_dist}"
    );

    // EXIF Orientation 6 (rotate 90 CW) swaps width & height
    let oriented = decoder
        .decode(png_a, Some(6))
        .await
        .expect("decode with orientation 6");
    assert_eq!(oriented.width, 600);
    assert_eq!(oriented.height, 800);
}

#[tokio::test]
async fn non_destructive_edit_pipeline_and_db_persistence() {
    let tdb = TestDb::new().await;
    let user = create_user(&tdb.db, "edit@example.com", "pw123", false, None).await;
    let asset_id = create_asset(&tdb.db, user.id, "photo.png", AssetVisibility::Timeline).await;

    let src = generate_gradient_image(400, 200);
    let src_bytes = encode_png_bytes(&src);

    let ops = vec![
        EditOperation::Crop {
            x: 50,
            y: 20,
            width: 200,
            height: 100,
        },
        EditOperation::Rotate { angle: 90.0 },
        EditOperation::Mirror {
            axis: MirrorAxis::Horizontal,
        },
        EditOperation::Adjust {
            brightness: 0.1,
            contrast: 0.2,
            saturation: 0.15,
        },
    ];

    let edited = apply_edits(&src_bytes, &ops).expect("apply edits");
    // 200x100 rotated 90 deg -> 100x200
    assert_eq!(edited.width(), 100);
    assert_eq!(edited.height(), 200);

    // Out-of-bounds crop must fail cleanly
    let bad_crop = apply_edits(
        &src_bytes,
        &[EditOperation::Crop {
            x: 350,
            y: 0,
            width: 100,
            height: 50,
        }],
    );
    assert!(matches!(bad_crop, Err(ApiError::BadRequest(_))));

    // Persist edits on TestDb
    let saved = save_asset_edits(&tdb.db, asset_id, &ops)
        .await
        .expect("save asset edits");
    assert_eq!(saved.len(), 4);

    let is_edited: bool = sqlx::query_scalar("SELECT is_edited FROM assets WHERE id = $1")
        .bind(asset_id.into_inner())
        .fetch_one(tdb.pool())
        .await
        .expect("query is_edited");
    assert!(is_edited, "assets.is_edited must be true after saving edits");

    let loaded = get_asset_edits(&tdb.db, asset_id)
        .await
        .expect("get asset edits");
    assert_eq!(loaded, ops);

    // Delete edits resets assets.is_edited = false
    delete_asset_edits(&tdb.db, asset_id)
        .await
        .expect("delete asset edits");
    let is_edited_after: bool = sqlx::query_scalar("SELECT is_edited FROM assets WHERE id = $1")
        .bind(asset_id.into_inner())
        .fetch_one(tdb.pool())
        .await
        .expect("query is_edited after delete");
    assert!(!is_edited_after);
    assert!(
        get_asset_edits(&tdb.db, asset_id)
            .await
            .expect("empty edits")
            .is_empty()
    );

    tdb.cleanup().await;
}

#[tokio::test]
async fn xmp_sidecar_roundtrip_composite_extractor_and_locked_properties() {
    let tmp = TempDir::new("immich_xmp_test");
    let img_path = tmp.0.join("DSC_0001.png");
    let img = generate_gradient_image(120, 80);
    let png_bytes = encode_png_bytes(&img);
    tokio::fs::write(&img_path, &png_bytes)
        .await
        .expect("write png");

    let xmp_in = XmpData {
        rating: Some(5),
        description: Some("Fjord sunset & mountain <view>".into()),
        tags: vec!["landscape".into(), "norway".into(), "sunset".into()],
        date_time_original: Some(Utc.with_ymd_and_hms(2026, 7, 15, 19, 30, 0).unwrap()),
        latitude: Some(60.391263),
        longitude: Some(5.322054),
        altitude: Some(124.5),
    };

    let sidecar = sidecar_path_for(&img_path);
    write_xmp_sidecar(&sidecar, &xmp_in)
        .await
        .expect("write xmp");
    let parsed = read_xmp_sidecar(&sidecar)
        .await
        .expect("read xmp")
        .expect("sidecar exists");

    assert_eq!(parsed.rating, xmp_in.rating);
    assert_eq!(parsed.description, xmp_in.description);
    assert_eq!(parsed.tags, xmp_in.tags);
    assert_eq!(parsed.date_time_original, xmp_in.date_time_original);
    assert!((parsed.latitude.unwrap() - 60.391263).abs() < 1e-6);
    assert!((parsed.longitude.unwrap() - 5.322054).abs() < 1e-6);
    assert!((parsed.altitude.unwrap() - 124.5).abs() < 1e-2);

    // ExiftoolSubprocessExtractor gracefully returns None when binary is absent
    let absent_exiftool =
        ExiftoolSubprocessExtractor::with_binary(None, TimeoutPolicy::default());
    assert!(!absent_exiftool.is_available());
    assert!(
        absent_exiftool
            .extract_file(&img_path)
            .await
            .expect("graceful fallback")
            .is_none()
    );

    let composite = CompositeMetadataExtractor::with_exiftool(absent_exiftool);
    let extracted = composite
        .extract(Some(&img_path), Some(&png_bytes))
        .await
        .expect("composite extract");
    assert_eq!(extracted.rating, Some(5));
    assert_eq!(
        extracted.description.as_deref(),
        Some("Fjord sunset & mountain <view>")
    );
    assert_eq!(extracted.tags.len(), 3);

    // Persist EXIF respecting locked_properties
    let tdb = TestDb::new().await;
    let user = create_user(&tdb.db, "meta@example.com", "pw123", false, None).await;
    let asset_id = create_asset(&tdb.db, user.id, "DSC_0001.png", AssetVisibility::Timeline).await;

    sqlx::query(
        "UPDATE asset_exif SET description = 'Locked user caption', locked_properties = ARRAY['description'] WHERE asset_id = $1",
    )
    .bind(asset_id.into_inner())
    .execute(tdb.pool())
    .await
    .expect("lock description");

    let mut meta_to_save: ExtractedMetadata = extracted;
    meta_to_save.make = Some("Sony".into());
    persist_asset_exif(&tdb.db, asset_id, &meta_to_save, Some(png_bytes.len() as i64))
        .await
        .expect("persist exif");

    let row = sqlx::query("SELECT make, description, rating, tags FROM asset_exif WHERE asset_id = $1")
        .bind(asset_id.into_inner())
        .fetch_one(tdb.pool())
        .await
        .expect("fetch asset_exif");
    assert_eq!(row.try_get::<Option<String>, _>("make").unwrap().as_deref(), Some("Sony"));
    assert_eq!(
        row.try_get::<String, _>("description").unwrap(),
        "Locked user caption"
    );
    assert_eq!(row.try_get::<Option<i16>, _>("rating").unwrap(), Some(5));
    assert_eq!(
        row.try_get::<Option<Vec<String>>, _>("tags").unwrap().unwrap(),
        vec!["landscape", "norway", "sunset"]
    );

    tdb.cleanup().await;
}

#[tokio::test]
async fn motion_photo_extraction_and_live_photo_cid_pairing() {
    // Construct a real JPEG + APP1 XMP MicroVideoOffset + synthetic MP4 ftyp tail
    let img = generate_gradient_image(64, 64);
    let base_jpeg = encode_jpeg_bytes(&img);
    let fake_mp4: Vec<u8> = [
        &0x0000_0018u32.to_be_bytes()[..],
        b"ftypmp42",
        &[0, 0, 0, 0],
        b"mp42isom",
        b"mdat\x00\x00\x00\x10payload!",
    ]
    .concat();

    let xmp_xml = format!(
        r#"<x:xmpmeta xmlns:x="adobe:ns:meta/"><rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"><rdf:Description GCamera:MicroVideo="1" GCamera:MicroVideoOffset="{}"/></rdf:RDF></x:xmpmeta>"#,
        fake_mp4.len()
    );
    let mut app1_payload = b"http://ns.adobe.com/xap/1.0/\0".to_vec();
    app1_payload.extend_from_slice(xmp_xml.as_bytes());
    let seg_len = (app1_payload.len() + 2) as u16;

    let mut motion_jpeg = Vec::new();
    motion_jpeg.extend_from_slice(&base_jpeg[..2]); // SOI
    motion_jpeg.extend_from_slice(&[0xFF, 0xE1]);
    motion_jpeg.extend_from_slice(&seg_len.to_be_bytes());
    motion_jpeg.extend_from_slice(&app1_payload);
    motion_jpeg.extend_from_slice(&base_jpeg[2..]);
    let expected_offset = motion_jpeg.len();
    motion_jpeg.extend_from_slice(&fake_mp4);

    assert_eq!(detect_motion_photo_offset(&motion_jpeg), Some(expected_offset));
    let extracted = extract_motion_photo_mp4(&motion_jpeg)
        .expect("extract motion photo")
        .expect("some motion photo");
    assert_eq!(extracted.mp4_offset, expected_offset);
    assert_eq!(extracted.mp4_bytes.as_ref(), fake_mp4.as_slice());
    assert!(!extracted.mp4_sha1.is_empty());
    assert!(!extracted.mp4_sha256.is_empty());

    // Fallback scan without XMP header (EOI + ftyp)
    let mut raw_motion = base_jpeg.clone();
    raw_motion.extend_from_slice(&fake_mp4);
    assert_eq!(detect_motion_photo_offset(&raw_motion), Some(base_jpeg.len()));

    // Non-motion JPEG returns None
    assert!(extract_motion_photo_mp4(&base_jpeg).unwrap().is_none());

    // Live Photo CID pairing on TestDb (strict owner match)
    let tdb = TestDb::new().await;
    let owner_a = create_user(&tdb.db, "a@example.com", "pw", false, None).await;
    let owner_b = create_user(&tdb.db, "b@example.com", "pw", false, None).await;

    let img_a = create_asset(&tdb.db, owner_a.id, "IMG_1001.HEIC", AssetVisibility::Timeline).await;
    let vid_a = create_asset(&tdb.db, owner_a.id, "IMG_1001.MOV", AssetVisibility::Timeline).await;
    let vid_b = create_asset(&tdb.db, owner_b.id, "IMG_1001.MOV", AssetVisibility::Timeline).await;

    sqlx::query("UPDATE assets SET type = 'VIDEO' WHERE id IN ($1, $2)")
        .bind(vid_a.into_inner())
        .bind(vid_b.into_inner())
        .execute(tdb.pool())
        .await
        .expect("mark videos");

    let shared_cid = "APPLE-CID-99887766";
    // First set CID on owner_b's video only -> owner_a's image must NOT pair cross-owner!
    sqlx::query("UPDATE asset_exif SET live_photo_cid = $2 WHERE asset_id IN ($1, $3)")
        .bind(img_a.into_inner())
        .bind(shared_cid)
        .bind(vid_b.into_inner())
        .execute(tdb.pool())
        .await
        .expect("set cid on A image and B video");

    let no_cross = pair_live_photo_by_cid(&tdb.db, owner_a.id, img_a, AssetType::Image, shared_cid)
        .await
        .expect("cross owner query");
    assert!(no_cross.is_none(), "must never pair across different owners");

    // Now set same CID on owner_a's video -> must pair and hide video
    sqlx::query("UPDATE asset_exif SET live_photo_cid = $2 WHERE asset_id = $1")
        .bind(vid_a.into_inner())
        .bind(shared_cid)
        .execute(tdb.pool())
        .await
        .expect("set cid on owner_a video");

    let paired = pair_live_photo_by_cid(&tdb.db, owner_a.id, img_a, AssetType::Image, shared_cid)
        .await
        .expect("pair live photo")
        .expect("paired result");
    assert_eq!(paired.image_asset_id, img_a);
    assert_eq!(paired.video_asset_id, vid_a);

    let linked_vid: Option<Uuid> =
        sqlx::query_scalar("SELECT live_photo_video_id FROM assets WHERE id = $1")
            .bind(img_a.into_inner())
            .fetch_one(tdb.pool())
            .await
            .expect("check live_photo_video_id");
    assert_eq!(linked_vid, Some(vid_a.into_inner()));

    let vid_vis: String = sqlx::query_scalar("SELECT visibility FROM assets WHERE id = $1")
        .bind(vid_a.into_inner())
        .fetch_one(tdb.pool())
        .await
        .expect("check video visibility");
    assert_eq!(vid_vis, AssetVisibility::Hidden.as_str());

    tdb.cleanup().await;
}

#[tokio::test]
async fn hls_playlists_segment_validation_session_lifecycle_and_security() {
    // 1. Strict segment filename validation
    assert_eq!(validate_segment_filename("init.mp4").unwrap(), HlsSegmentKind::Init);
    assert_eq!(validate_segment_filename("seg_0.m4s").unwrap(), HlsSegmentKind::Media(0));
    assert_eq!(validate_segment_filename("seg_42.m4s").unwrap(), HlsSegmentKind::Media(42));

    for bad in [
        "../etc/passwd",
        "../../init.mp4",
        "foo.ts",
        "seg_-1.m4s",
        "seg_.m4s",
        "seg_1a.m4s",
        "sub/seg_0.m4s",
        "init.mp4\0",
        "",
    ] {
        assert!(
            matches!(validate_segment_filename(bad), Err(ApiError::BadRequest(_))),
            "expected rejection for segment filename {bad:?}"
        );
    }

    // 2. Variant ladder + master/media playlist generation
    let ladder_1080 = compute_variant_ladder(1920, 1080, VideoCodec::H264);
    let heights: Vec<i16> = ladder_1080.iter().map(|v| v.resolution).collect();
    assert_eq!(heights, vec![480, 720, 1080]);

    let ladder_4k = compute_variant_ladder(3840, 2160, VideoCodec::Hevc);
    let heights_4k: Vec<i16> = ladder_4k.iter().map(|v| v.resolution).collect();
    assert_eq!(heights_4k, vec![480, 720, 1080, 1440, 2160]);

    // 3. Principal-bound HLS session lifecycle on TestDb
    let tdb = TestDb::new().await;
    let user1 = create_user(&tdb.db, "hls1@example.com", "pw", false, None).await;
    let user2 = create_user(&tdb.db, "hls2@example.com", "pw", false, None).await;
    let asset_id = create_asset(&tdb.db, user1.id, "clip.mp4", AssetVisibility::Timeline).await;
    let album_id = create_album(&tdb.db, user1.id, "Videos").await;
    let (link_id, _key) = create_album_shared_link(&tdb.db, user1.id, album_id).await;

    let now = Utc::now();
    let session = create_hls_session(
        &tdb.db,
        asset_id,
        HlsPrincipal::User(user1.id),
        ChronoDuration::minutes(30),
        &ladder_1080,
        &[4_000_000, 4_000_000, 2_500_000],
        now,
    )
    .await
    .expect("create user hls session");

    let master = generate_master_playlist(session.id, &session.variants, "/api/assets/hls");
    assert!(master.contains("#EXTM3U"));
    assert!(master.contains("RESOLUTION="));
    assert!(master.contains("/index.m3u8"));

    let segs = get_hls_variant_segments(&tdb.db, session.variants[0].id)
        .await
        .expect("get segments");
    let media_pl = generate_media_playlist(&segs);
    assert!(media_pl.contains("#EXT-X-MAP:URI=\"init.mp4\""));
    assert!(media_pl.contains("seg_0.m4s"));
    assert!(media_pl.contains("seg_2.m4s"));
    assert!(media_pl.contains("#EXT-X-ENDLIST"));

    // Same user succeeds
    let fetched = get_hls_session(
        &tdb.db,
        session.id,
        HlsPrincipal::User(user1.id),
        now + ChronoDuration::minutes(5),
    )
    .await
    .expect("owner gets session");
    assert_eq!(fetched.variants.len(), 3);

    // Different user or shared link is forbidden
    assert!(matches!(
        get_hls_session(&tdb.db, session.id, HlsPrincipal::User(user2.id), now).await,
        Err(ApiError::Forbidden(_))
    ));
    assert!(matches!(
        get_hls_session(&tdb.db, session.id, HlsPrincipal::SharedLink(link_id), now).await,
        Err(ApiError::Forbidden(_))
    ));

    // Expired session returns Unauthorized
    assert!(matches!(
        get_hls_session(
            &tdb.db,
            session.id,
            HlsPrincipal::User(user1.id),
            now + ChronoDuration::minutes(31)
        )
        .await,
        Err(ApiError::Unauthorized(_))
    ));

    // Shared-link-bound session works for its shared link and is cleaned up on expiry
    let link_session = create_hls_session(
        &tdb.db,
        asset_id,
        HlsPrincipal::SharedLink(link_id),
        ChronoDuration::minutes(10),
        &ladder_1080[..1],
        &[4_000_000],
        now,
    )
    .await
    .expect("create shared link hls session");

    let fetched_link = get_hls_session(
        &tdb.db,
        link_session.id,
        HlsPrincipal::SharedLink(link_id),
        now + ChronoDuration::minutes(1),
    )
    .await
    .expect("shared link fetches its session");
    assert_eq!(fetched_link.id, link_session.id);

    // Revoke user session
    revoke_hls_session(&tdb.db, session.id, HlsPrincipal::User(user1.id))
        .await
        .expect("revoke session");
    assert!(matches!(
        get_hls_session(&tdb.db, session.id, HlsPrincipal::User(user1.id), now).await,
        Err(ApiError::NotFound(_))
    ));

    // Cleanup expired sessions removes link_session
    let deleted = cleanup_expired_hls_sessions(&tdb.db, now + ChronoDuration::minutes(15))
        .await
        .expect("cleanup expired");
    assert_eq!(deleted, 1);

    tdb.cleanup().await;
}

#[tokio::test]
async fn ffmpeg_probe_transcode_hls_segment_and_security_rejections() {
    // 1. Demuxer & input hardening rejections
    assert!(matches!(
        validate_demuxer_name("hls"),
        Err(ApiError::BadRequest(_))
    ));
    assert!(matches!(
        validate_demuxer_name("hls,applehttp"),
        Err(ApiError::BadRequest(_))
    ));
    assert!(matches!(
        validate_demuxer_name("concat"),
        Err(ApiError::BadRequest(_))
    ));
    assert!(validate_demuxer_name("mov,mp4,m4a,3gp,3g2,mj2").is_ok());

    let hls_ffprobe_json = br#"{
        "streams": [{"index": 0, "codec_type": "video", "codec_name": "h264", "width": 640, "height": 480}],
        "format": {"format_name": "hls", "format_long_name": "Apple HTTP Live Streaming"}
    }"#;
    assert!(matches!(
        parse_ffprobe_json(hls_ffprobe_json),
        Err(ApiError::BadRequest(_))
    ));

    let concat_ffprobe_json = br#"{
        "streams": [{"index": 0, "codec_type": "video", "codec_name": "h264", "width": 640, "height": 480}],
        "format": {"format_name": "concat", "format_long_name": "Virtual concatenation script"}
    }"#;
    assert!(matches!(
        parse_ffprobe_json(concat_ffprobe_json),
        Err(ApiError::BadRequest(_))
    ));

    // Non-file URL schemes & .m3u8 playlists must be rejected
    assert!(harden_ffmpeg_input(std::path::Path::new("https://evil.example/a.mp4")).is_err());
    assert!(harden_ffmpeg_input(std::path::Path::new("concat:/etc/passwd")).is_err());

    let tmp = TempDir::new("immich_ffmpeg_test");
    let playlist = tmp.0.join("evil.m3u8");
    tokio::fs::write(&playlist, b"#EXTM3U\n#EXT-X-VERSION:3\n")
        .await
        .unwrap();
    assert!(
        matches!(
            probe_video(&playlist, &TimeoutPolicy::default()).await,
            Err(ApiError::BadRequest(_))
        ),
        "probing .m3u8 must be rejected"
    );

    // 2. Generate real MP4 with FFmpeg, probe it, persist to TestDb, transcode, and emit fMP4 HLS segments
    let ffmpeg = find_ffmpeg_binary().expect("ffmpeg installed");
    let input_mp4 = tmp.0.join("sample.mp4");
    let gen_status = Command::new(&ffmpeg)
        .args([
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=2:size=640x480:rate=24",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=2",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
        ])
        .arg(&input_mp4)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await
        .expect("run ffmpeg to generate sample.mp4");
    assert!(gen_status.success(), "sample.mp4 generation failed");

    let timeouts = TimeoutPolicy::default();
    let probe = probe_video(&input_mp4, &timeouts)
        .await
        .expect("probe real mp4");
    assert_eq!(probe.codec_name, "h264");
    assert_eq!(probe.width, Some(640));
    assert_eq!(probe.height, Some(480));
    assert!(probe.audio.is_some());
    assert!(probe.duration_ms.unwrap_or(0) >= 1500);

    // Persist probe to TestDb
    let tdb = TestDb::new().await;
    let user = create_user(&tdb.db, "vid@example.com", "pw", false, None).await;
    let asset_id = create_asset(&tdb.db, user.id, "sample.mp4", AssetVisibility::Timeline).await;
    sqlx::query("UPDATE assets SET type = 'VIDEO' WHERE id = $1")
        .bind(asset_id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    persist_video_probe(&tdb.db, asset_id, &probe, None)
        .await
        .expect("persist video probe");

    let stored_codec: String =
        sqlx::query_scalar("SELECT codec_name FROM asset_video WHERE asset_id = $1")
            .bind(asset_id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .expect("fetch asset_video");
    assert_eq!(stored_codec, "h264");

    let stored_audio: String =
        sqlx::query_scalar("SELECT codec_name FROM asset_audio WHERE asset_id = $1")
            .bind(asset_id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .expect("fetch asset_audio");
    assert_eq!(stored_audio, "aac");

    // Transcode with bounded limiter & verify hardened args
    let limiter = TranscodeLimiter::new(2, 1);
    let out_mp4 = tmp.0.join("transcoded.mp4");
    let mut tx_opts = TranscodeOptions::for_user(user.id, input_mp4.clone(), out_mp4.clone());
    tx_opts.target_height = Some(360);
    tx_opts.preset = "ultrafast".into();

    let built_args = build_ffmpeg_transcode_args(&tx_opts, Some(&probe)).expect("build args");
    assert!(built_args.windows(2).any(|w| w == ["-protocol_whitelist", "file"]));
    assert!(built_args.iter().any(|a| a.starts_with("file:")));

    transcode_video(&tx_opts, &limiter, &timeouts)
        .await
        .expect("transcode real mp4");
    let out_probe = probe_video(&out_mp4, &timeouts)
        .await
        .expect("probe transcoded mp4");
    assert_eq!(out_probe.height, Some(360));

    // Generate on-the-fly fMP4 HLS init.mp4 and seg_0.m4s
    let ladder = compute_variant_ladder(640, 480, VideoCodec::H264);
    let init_bytes = generate_hls_segment(
        &input_mp4,
        user.id,
        &ladder[0],
        "init.mp4",
        0.0,
        2.0,
        TranscodeHwAccel::Disabled,
        &limiter,
        &timeouts,
    )
    .await
    .expect("generate init.mp4");
    assert!(!init_bytes.is_empty());

    let seg0_bytes = generate_hls_segment(
        &input_mp4,
        user.id,
        &ladder[0],
        "seg_0.m4s",
        0.0,
        2.0,
        TranscodeHwAccel::Disabled,
        &limiter,
        &timeouts,
    )
    .await
    .expect("generate seg_0.m4s");
    assert!(!seg0_bytes.is_empty());

    // Reject path traversal in generate_hls_segment before invoking FFmpeg
    assert!(matches!(
        generate_hls_segment(
            &input_mp4,
            user.id,
            &ladder[0],
            "../etc/passwd",
            0.0,
            2.0,
            TranscodeHwAccel::Disabled,
            &limiter,
            &timeouts,
        )
        .await,
        Err(ApiError::BadRequest(_))
    ));

    tdb.cleanup().await;
    assert_eq!(AssetStatus::Active.as_str(), "active");
}
