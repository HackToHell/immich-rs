use async_trait::async_trait;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Utc};
use exif::{Exif, In, Reader, Tag, Value};
use immich_core::{ApiError, ApiResult, AssetId, TimeoutPolicy, with_timeout};
use immich_db::Db;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;
use tokio::process::Command;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExtractedMetadata {
    pub make: Option<String>,
    pub model: Option<String>,
    pub lens_model: Option<String>,
    pub iso: Option<i32>,
    pub f_number: Option<f64>,
    pub focal_length: Option<f64>,
    pub exposure_time: Option<String>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub altitude: Option<f64>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub modify_date: Option<DateTime<Utc>>,
    pub time_zone: Option<String>,
    pub orientation: Option<String>,
    pub exif_image_width: Option<i32>,
    pub exif_image_height: Option<i32>,
    pub description: Option<String>,
    pub rating: Option<i16>,
    pub tags: Vec<String>,
    pub live_photo_cid: Option<String>,
    pub projection_type: Option<String>,
    pub profile_description: Option<String>,
    pub colorspace: Option<String>,
    pub bits_per_sample: Option<i32>,
}

impl ExtractedMetadata {
    pub fn orientation_u16(&self) -> Option<u16> {
        self.orientation
            .as_deref()
            .and_then(|s| s.trim().parse::<u16>().ok())
            .filter(|v| (1..=8).contains(v))
    }

    pub fn merge_missing_from(&mut self, other: ExtractedMetadata) {
        if self.make.is_none() { self.make = other.make; }
        if self.model.is_none() { self.model = other.model; }
        if self.lens_model.is_none() { self.lens_model = other.lens_model; }
        if self.iso.is_none() { self.iso = other.iso; }
        if self.f_number.is_none() { self.f_number = other.f_number; }
        if self.focal_length.is_none() { self.focal_length = other.focal_length; }
        if self.exposure_time.is_none() { self.exposure_time = other.exposure_time; }
        if self.latitude.is_none() { self.latitude = other.latitude; }
        if self.longitude.is_none() { self.longitude = other.longitude; }
        if self.altitude.is_none() { self.altitude = other.altitude; }
        if self.date_time_original.is_none() { self.date_time_original = other.date_time_original; }
        if self.modify_date.is_none() { self.modify_date = other.modify_date; }
        if self.time_zone.is_none() { self.time_zone = other.time_zone; }
        if self.orientation.is_none() { self.orientation = other.orientation; }
        if self.exif_image_width.is_none() { self.exif_image_width = other.exif_image_width; }
        if self.exif_image_height.is_none() { self.exif_image_height = other.exif_image_height; }
        if self.description.as_deref().unwrap_or("").is_empty() {
            self.description = other.description;
        }
        if self.rating.is_none() { self.rating = other.rating; }
        if self.tags.is_empty() {
            self.tags = other.tags;
        } else {
            for t in other.tags {
                if !self.tags.contains(&t) {
                    self.tags.push(t);
                }
            }
        }
        if self.live_photo_cid.is_none() { self.live_photo_cid = other.live_photo_cid; }
        if self.projection_type.is_none() { self.projection_type = other.projection_type; }
        if self.profile_description.is_none() { self.profile_description = other.profile_description; }
        if self.colorspace.is_none() { self.colorspace = other.colorspace; }
        if self.bits_per_sample.is_none() { self.bits_per_sample = other.bits_per_sample; }
    }

    pub fn apply_xmp_sidecar(&mut self, xmp: XmpData) {
        if let Some(r) = xmp.rating {
            self.rating = Some(r);
        }
        if let Some(desc) = xmp.description {
            self.description = Some(desc);
        }
        if !xmp.tags.is_empty() {
            for t in xmp.tags {
                if !self.tags.contains(&t) {
                    self.tags.push(t);
                }
            }
        }
        if let Some(dt) = xmp.date_time_original {
            self.date_time_original = Some(dt);
        }
        if let Some(lat) = xmp.latitude {
            self.latitude = Some(lat);
        }
        if let Some(lon) = xmp.longitude {
            self.longitude = Some(lon);
        }
        if let Some(alt) = xmp.altitude {
            self.altitude = Some(alt);
        }
    }
}

#[async_trait]
pub trait MetadataExtractor: Send + Sync + 'static {
    async fn extract(
        &self,
        path: Option<&Path>,
        bytes: Option<&[u8]>,
    ) -> ApiResult<ExtractedMetadata>;
}

/// Pure-Rust EXIF extractor backed by `kamadak-exif`.
#[derive(Debug, Clone, Default)]
pub struct KamadakExifExtractor;

impl KamadakExifExtractor {
    pub fn extract_from_bytes(&self, bytes: &[u8]) -> ApiResult<ExtractedMetadata> {
        let mut cursor = Cursor::new(bytes);
        let Ok(exif) = Reader::new().read_from_container(&mut cursor) else {
            return Ok(ExtractedMetadata::default());
        };
        Ok(parse_kamadak_exif(&exif))
    }
}

#[async_trait]
impl MetadataExtractor for KamadakExifExtractor {
    async fn extract(
        &self,
        path: Option<&Path>,
        bytes: Option<&[u8]>,
    ) -> ApiResult<ExtractedMetadata> {
        if let Some(b) = bytes {
            return self.extract_from_bytes(b);
        }
        if let Some(p) = path {
            let p = p.to_path_buf();
            return tokio::task::spawn_blocking(move || {
                let data = std::fs::read(&p).map_err(|e| {
                    ApiError::Internal(format!("failed to read {}: {e}", p.display()))
                })?;
                KamadakExifExtractor.extract_from_bytes(&data)
            })
            .await
            .map_err(|e| ApiError::Internal(format!("exif extract task panicked: {e}")))?;
        }
        Ok(ExtractedMetadata::default())
    }
}

fn parse_kamadak_exif(exif: &Exif) -> ExtractedMetadata {
    let mut meta = ExtractedMetadata {
        make: exif_ascii(exif, Tag::Make),
        model: exif_ascii(exif, Tag::Model),
        lens_model: exif_ascii(exif, Tag::LensModel),
        ..Default::default()
    };

    if let Some(f) = exif.get_field(Tag::PhotographicSensitivity, In::PRIMARY) {
        meta.iso = f.value.get_uint(0).map(|v| v as i32);
    }
    if let Some(f) = exif.get_field(Tag::FNumber, In::PRIMARY) {
        meta.f_number = rational_to_f64(&f.value, 0);
    }
    if let Some(f) = exif.get_field(Tag::FocalLength, In::PRIMARY) {
        meta.focal_length = rational_to_f64(&f.value, 0);
    }
    if let Some(f) = exif.get_field(Tag::ExposureTime, In::PRIMARY)
        && let Value::Rational(ref v) = f.value
        && let Some(r) = v.first()
        && r.denom > 0
    {
        if r.num == 1 && r.denom > 1 {
            meta.exposure_time = Some(format!("1/{}", r.denom));
        } else if r.num < r.denom && r.denom % r.num == 0 {
            meta.exposure_time = Some(format!("1/{}", r.denom / r.num));
        } else {
            meta.exposure_time = Some(
                format!("{:.4}", r.to_f64())
                    .trim_end_matches('0')
                    .trim_end_matches('.')
                    .to_string(),
            );
        }
    }

    if let Some(f) = exif.get_field(Tag::Orientation, In::PRIMARY)
        && let Some(v) = f.value.get_uint(0)
        && (1..=8).contains(&v)
    {
        meta.orientation = Some(v.to_string());
    }

    meta.exif_image_width = exif
        .get_field(Tag::PixelXDimension, In::PRIMARY)
        .or_else(|| exif.get_field(Tag::ImageWidth, In::PRIMARY))
        .and_then(|f| f.value.get_uint(0))
        .map(|v| v as i32);

    meta.exif_image_height = exif
        .get_field(Tag::PixelYDimension, In::PRIMARY)
        .or_else(|| exif.get_field(Tag::ImageLength, In::PRIMARY))
        .and_then(|f| f.value.get_uint(0))
        .map(|v| v as i32);

    meta.description = exif_ascii(exif, Tag::ImageDescription);

    if let Some(f) = exif.get_field(Tag::BitsPerSample, In::PRIMARY) {
        meta.bits_per_sample = f.value.get_uint(0).map(|v| v as i32);
    }

    let offset_orig = exif_ascii(exif, Tag::OffsetTimeOriginal)
        .or_else(|| exif_ascii(exif, Tag::OffsetTime));
    if let Some(ref tz) = offset_orig {
        meta.time_zone = Some(tz.clone());
    }

    if let Some(dt_str) = exif_ascii(exif, Tag::DateTimeOriginal) {
        meta.date_time_original = parse_exif_datetime(&dt_str, offset_orig.as_deref());
    }
    if let Some(dt_str) = exif_ascii(exif, Tag::DateTime) {
        let off = exif_ascii(exif, Tag::OffsetTime);
        meta.modify_date = parse_exif_datetime(&dt_str, off.as_deref());
    }

    // GPS Coordinates
    if let Some(lat) = parse_gps_coord(exif, Tag::GPSLatitude, Tag::GPSLatitudeRef, 'S') {
        meta.latitude = Some(lat);
    }
    if let Some(lon) = parse_gps_coord(exif, Tag::GPSLongitude, Tag::GPSLongitudeRef, 'W') {
        meta.longitude = Some(lon);
    }
    if let Some(f) = exif.get_field(Tag::GPSAltitude, In::PRIMARY)
        && let Some(mut alt) = rational_to_f64(&f.value, 0)
    {
        if let Some(ref_field) = exif.get_field(Tag::GPSAltitudeRef, In::PRIMARY)
            && ref_field.value.get_uint(0) == Some(1)
        {
            alt = -alt;
        }
        meta.altitude = Some(alt);
    }

    meta
}

fn exif_ascii(exif: &Exif, tag: Tag) -> Option<String> {
    let field = exif.get_field(tag, In::PRIMARY)?;
    match &field.value {
        Value::Ascii(items) => {
            let joined = items
                .iter()
                .filter_map(|b| std::str::from_utf8(b).ok())
                .map(|s| s.trim_matches('\0').trim())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            if joined.is_empty() { None } else { Some(joined) }
        }
        _ => {
            let s = field.display_value().to_string();
            let s = s.trim_matches('"').trim();
            if s.is_empty() { None } else { Some(s.to_string()) }
        }
    }
}

fn rational_to_f64(value: &Value, index: usize) -> Option<f64> {
    match value {
        Value::Rational(v) => v
            .get(index)
            .filter(|r| r.denom != 0)
            .map(|r| r.to_f64()),
        Value::SRational(v) => v
            .get(index)
            .filter(|r| r.denom != 0)
            .map(|r| r.to_f64()),
        _ => None,
    }
}

fn parse_gps_coord(exif: &Exif, coord_tag: Tag, ref_tag: Tag, neg_char: char) -> Option<f64> {
    let f = exif.get_field(coord_tag, In::PRIMARY)?;
    let deg = rational_to_f64(&f.value, 0)?;
    let min = rational_to_f64(&f.value, 1).unwrap_or(0.0);
    let sec = rational_to_f64(&f.value, 2).unwrap_or(0.0);
    let mut val = deg + (min / 60.0) + (sec / 3600.0);
    if !val.is_finite() {
        return None;
    }
    if let Some(rf) = exif_ascii(exif, ref_tag)
        && rf.chars().next().is_some_and(|c| c.eq_ignore_ascii_case(&neg_char))
    {
        val = -val.abs();
    }
    Some(val)
}

fn parse_exif_datetime(raw: &str, offset: Option<&str>) -> Option<DateTime<Utc>> {
    let cleaned = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(cleaned) {
        return Some(dt.with_timezone(&Utc));
    }
    let naive = NaiveDateTime::parse_from_str(cleaned, "%Y:%m:%d %H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(cleaned, "%Y-%m-%d %H:%M:%S"))
        .or_else(|_| NaiveDateTime::parse_from_str(cleaned, "%Y-%m-%dT%H:%M:%S"))
        .ok()?;
    if let Some(off_str) = offset
        && let Ok(fixed) = off_str.trim().parse::<FixedOffset>()
        && let Some(local) = fixed.from_local_datetime(&naive).single()
    {
        return Some(local.with_timezone(&Utc));
    }
    Some(Utc.from_utc_datetime(&naive))
}

// ---------- XMP XML Sidecar Reader / Writer ----------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct XmpData {
    pub rating: Option<i16>,
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub altitude: Option<f64>,
}

pub fn sidecar_path_for(asset_path: &Path) -> PathBuf {
    let mut os = asset_path.as_os_str().to_os_string();
    os.push(".xmp");
    PathBuf::from(os)
}

pub fn infer_mime_type(path: &Path) -> Option<String> {
    mime_guess::from_path(path)
        .first()
        .map(|m| m.essence_str().to_string())
}

pub async fn read_xmp_sidecar(path: &Path) -> ApiResult<Option<XmpData>> {
    if !tokio::fs::try_exists(path).await.unwrap_or(false) {
        return Ok(None);
    }
    let xml = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| ApiError::Internal(format!("failed to read XMP {}: {e}", path.display())))?;
    Ok(Some(parse_xmp_sidecar(&xml)?))
}

pub async fn write_xmp_sidecar(path: &Path, data: &XmpData) -> ApiResult<()> {
    let xml = render_xmp_sidecar(data);
    tokio::fs::write(path, xml.as_bytes())
        .await
        .map_err(|e| ApiError::Internal(format!("failed to write XMP {}: {e}", path.display())))?;
    Ok(())
}

pub fn render_xmp_sidecar(data: &XmpData) -> String {
    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str("<x:xmpmeta xmlns:x=\"adobe:ns:meta/\">\n");
    out.push_str("  <rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\">\n");
    out.push_str("    <rdf:Description rdf:about=\"\"\n");
    out.push_str("        xmlns:xmp=\"http://ns.adobe.com/xap/1.0/\"\n");
    out.push_str("        xmlns:dc=\"http://purl.org/dc/elements/1.1/\"\n");
    out.push_str("        xmlns:exif=\"http://ns.adobe.com/exif/1.0/\"\n");
    out.push_str("        xmlns:photoshop=\"http://ns.adobe.com/photoshop/1.0/\">\n");

    if let Some(rating) = data.rating {
        let clamped = rating.clamp(1, 5);
        out.push_str(&format!("      <xmp:Rating>{clamped}</xmp:Rating>\n"));
    }
    if let Some(dt) = data.date_time_original {
        let iso = dt.to_rfc3339();
        out.push_str(&format!("      <exif:DateTimeOriginal>{iso}</exif:DateTimeOriginal>\n"));
        out.push_str(&format!("      <photoshop:DateCreated>{iso}</photoshop:DateCreated>\n"));
    }
    if let Some(lat) = data.latitude {
        out.push_str(&format!("      <exif:GPSLatitude>{lat:.8}</exif:GPSLatitude>\n"));
    }
    if let Some(lon) = data.longitude {
        out.push_str(&format!("      <exif:GPSLongitude>{lon:.8}</exif:GPSLongitude>\n"));
    }
    if let Some(alt) = data.altitude {
        out.push_str(&format!("      <exif:GPSAltitude>{alt:.3}</exif:GPSAltitude>\n"));
    }
    if let Some(ref desc) = data.description {
        let escaped = xml_escape(desc);
        out.push_str("      <dc:description>\n");
        out.push_str("        <rdf:Alt>\n");
        out.push_str(&format!("          <rdf:li xml:lang=\"x-default\">{escaped}</rdf:li>\n"));
        out.push_str("        </rdf:Alt>\n");
        out.push_str("      </dc:description>\n");
    }
    if !data.tags.is_empty() {
        out.push_str("      <dc:subject>\n");
        out.push_str("        <rdf:Bag>\n");
        for tag in &data.tags {
            let escaped = xml_escape(tag);
            out.push_str(&format!("          <rdf:li>{escaped}</rdf:li>\n"));
        }
        out.push_str("        </rdf:Bag>\n");
        out.push_str("      </dc:subject>\n");
    }

    out.push_str("    </rdf:Description>\n");
    out.push_str("  </rdf:RDF>\n");
    out.push_str("</x:xmpmeta>\n");
    out
}

pub fn parse_xmp_sidecar(xml: &str) -> ApiResult<XmpData> {
    let mut data = XmpData::default();

    if let Some(val) = extract_xmp_scalar(xml, "xmp:Rating")
        && let Ok(r) = val.trim().parse::<i16>()
        && (1..=5).contains(&r)
    {
        data.rating = Some(r);
    }

    if let Some(desc_block) = extract_xmp_element_body(xml, "dc:description") {
        let li_items = extract_rdf_li_values(&desc_block);
        if let Some(first) = li_items.into_iter().next() {
            data.description = Some(first);
        } else {
            let unesc = xml_unescape(strip_xml_tags(&desc_block).trim());
            if !unesc.is_empty() {
                data.description = Some(unesc);
            }
        }
    } else if let Some(attr) = extract_xmp_attr(xml, "dc:description") {
        data.description = Some(attr);
    }

    if let Some(subj_block) = extract_xmp_element_body(xml, "dc:subject") {
        data.tags = extract_rdf_li_values(&subj_block);
    }

    let dt_raw = extract_xmp_scalar(xml, "exif:DateTimeOriginal")
        .or_else(|| extract_xmp_scalar(xml, "photoshop:DateCreated"))
        .or_else(|| extract_xmp_scalar(xml, "xmp:CreateDate"));
    if let Some(raw) = dt_raw {
        data.date_time_original = parse_xmp_datetime(&raw);
    }

    if let Some(lat_raw) = extract_xmp_scalar(xml, "exif:GPSLatitude") {
        let lat_ref = extract_xmp_scalar(xml, "exif:GPSLatitudeRef");
        data.latitude = parse_xmp_gps(&lat_raw, lat_ref.as_deref(), 'S');
    }
    if let Some(lon_raw) = extract_xmp_scalar(xml, "exif:GPSLongitude") {
        let lon_ref = extract_xmp_scalar(xml, "exif:GPSLongitudeRef");
        data.longitude = parse_xmp_gps(&lon_raw, lon_ref.as_deref(), 'W');
    }
    if let Some(alt_raw) = extract_xmp_scalar(xml, "exif:GPSAltitude") {
        let alt_ref = extract_xmp_scalar(xml, "exif:GPSAltitudeRef");
        if let Ok(mut alt) = parse_rational_or_float(&alt_raw) {
            if alt_ref.as_deref().is_some_and(|r| r.trim() == "1") {
                alt = -alt.abs();
            }
            data.altitude = Some(alt);
        }
    }

    Ok(data)
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

fn xml_unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn strip_xml_tags(s: &str) -> String {
    static TAG_RE: OnceLock<Regex> = OnceLock::new();
    let re = TAG_RE.get_or_init(|| Regex::new(r"<[^>]+>").expect("valid tag regex"));
    re.replace_all(s, "").into_owned()
}

fn extract_xmp_element_body(xml: &str, tag: &str) -> Option<String> {
    let escaped_tag = regex::escape(tag);
    let pat = format!(r"(?s)<{escaped_tag}(?:\s[^>]*)?>(.*?)</{escaped_tag}>");
    let re = Regex::new(&pat).ok()?;
    let caps = re.captures(xml)?;
    Some(caps[1].to_string())
}

fn extract_xmp_attr(xml: &str, attr: &str) -> Option<String> {
    let escaped_attr = regex::escape(attr);
    let pat = format!(r#"(?s)\b{escaped_attr}\s*=\s*(?:"([^"]*)"|'([^']*)')"#);
    let re = Regex::new(&pat).ok()?;
    let caps = re.captures(xml)?;
    let val = caps.get(1).or_else(|| caps.get(2))?.as_str();
    Some(xml_unescape(val))
}

fn extract_xmp_scalar(xml: &str, tag: &str) -> Option<String> {
    if let Some(body) = extract_xmp_element_body(xml, tag) {
        let cleaned = xml_unescape(strip_xml_tags(&body).trim());
        if !cleaned.is_empty() {
            return Some(cleaned);
        }
    }
    extract_xmp_attr(xml, tag)
}

fn extract_rdf_li_values(block: &str) -> Vec<String> {
    static LI_RE: OnceLock<Regex> = OnceLock::new();
    let re = LI_RE.get_or_init(|| {
        Regex::new(r"(?s)<rdf:li(?:\s[^>]*)?>(.*?)</rdf:li>").expect("valid rdf:li regex")
    });
    re.captures_iter(block)
        .filter_map(|caps| {
            let text = xml_unescape(strip_xml_tags(&caps[1]).trim());
            if text.is_empty() { None } else { Some(text) }
        })
        .collect()
}

fn parse_xmp_datetime(raw: &str) -> Option<DateTime<Utc>> {
    let s = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Some(dt) = parse_exif_datetime(s, None) {
        return Some(dt);
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return d.and_hms_opt(0, 0, 0).map(|ndt| Utc.from_utc_datetime(&ndt));
    }
    None
}

fn parse_rational_or_float(raw: &str) -> Result<f64, ()> {
    let s = raw.trim();
    if let Some((num, den)) = s.split_once('/') {
        let n: f64 = num.trim().parse().map_err(|_| ())?;
        let d: f64 = den.trim().parse().map_err(|_| ())?;
        if d == 0.0 || !n.is_finite() || !d.is_finite() {
            return Err(());
        }
        return Ok(n / d);
    }
    let val: f64 = s.parse().map_err(|_| ())?;
    if val.is_finite() { Ok(val) } else { Err(()) }
}

fn parse_xmp_gps(raw: &str, ref_dir: Option<&str>, neg_char: char) -> Option<f64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let last_char = trimmed.chars().last()?;
    let (body, suffix_neg) = if matches!(last_char, 'N' | 'S' | 'E' | 'W' | 'n' | 's' | 'e' | 'w')
    {
        (&trimmed[..trimmed.len() - last_char.len_utf8()], Some(last_char))
    } else {
        (trimmed, None)
    };

    let mut val = if let Ok(v) = body.trim().parse::<f64>() {
        v
    } else if let Some((deg_s, min_s)) = body.split_once(',') {
        let deg: f64 = deg_s.trim().parse().ok()?;
        let min: f64 = min_s.trim().parse().ok()?;
        deg.signum() * (deg.abs() + min / 60.0)
    } else {
        return None;
    };

    if !val.is_finite() {
        return None;
    }
    let is_neg = suffix_neg.is_some_and(|c| c.eq_ignore_ascii_case(&neg_char))
        || ref_dir
            .and_then(|r| r.trim().chars().next())
            .is_some_and(|c| c.eq_ignore_ascii_case(&neg_char));
    if is_neg {
        val = -val.abs();
    }
    Some(val)
}

// ---------- Optional ExifTool Subprocess Extractor ----------

#[derive(Debug, Clone)]
pub struct ExiftoolSubprocessExtractor {
    binary_path: Option<PathBuf>,
    timeouts: TimeoutPolicy,
}

impl ExiftoolSubprocessExtractor {
    pub fn discover(timeouts: TimeoutPolicy) -> Self {
        Self {
            binary_path: find_executable_on_path("exiftool"),
            timeouts,
        }
    }

    pub fn with_binary(binary_path: Option<PathBuf>, timeouts: TimeoutPolicy) -> Self {
        Self {
            binary_path,
            timeouts,
        }
    }

    pub fn is_available(&self) -> bool {
        self.binary_path.is_some()
    }

    pub async fn extract_file(&self, path: &Path) -> ApiResult<Option<ExtractedMetadata>> {
        let Some(ref bin) = self.binary_path else {
            return Ok(None);
        };
        if path.as_os_str().to_string_lossy().contains('\0') {
            return Err(ApiError::BadRequest("invalid file path".into()));
        }
        let mut cmd = Command::new(bin);
        cmd.args(["-json", "-n", "-fast2", "--"])
            .arg(path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let output = with_timeout(self.timeouts.ffmpeg_probe(), "exiftool", async {
            cmd.output()
                .await
                .map_err(|e| ApiError::Internal(format!("exiftool spawn failed: {e}")))
        })
        .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            tracing::warn!("exiftool exited with {}: {}", output.status, stderr.trim());
            return Ok(None);
        }

        let entries: Vec<serde_json::Value> = serde_json::from_slice(&output.stdout)
            .map_err(|e| ApiError::Internal(format!("invalid exiftool json: {e}")))?;
        let Some(first) = entries.into_iter().next() else {
            return Ok(None);
        };
        Ok(Some(parse_exiftool_json(&first)))
    }
}

fn find_executable_on_path(bin_name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin_name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn parse_exiftool_json(v: &serde_json::Value) -> ExtractedMetadata {
    let mut m = ExtractedMetadata {
        make: v.get("Make").and_then(|x| x.as_str()).map(str::to_string),
        model: v.get("Model").and_then(|x| x.as_str()).map(str::to_string),
        lens_model: v.get("LensModel").and_then(|x| x.as_str()).map(str::to_string),
        iso: v.get("ISO").and_then(|x| x.as_i64()).map(|n| n as i32),
        f_number: v.get("FNumber").and_then(|x| x.as_f64()),
        focal_length: v.get("FocalLength").and_then(|x| x.as_f64()),
        exposure_time: v.get("ExposureTime").and_then(|x| {
            x.as_f64()
                .map(|f| f.to_string())
                .or_else(|| x.as_str().map(str::to_string))
        }),
        latitude: v.get("GPSLatitude").and_then(|x| x.as_f64()),
        longitude: v.get("GPSLongitude").and_then(|x| x.as_f64()),
        altitude: v.get("GPSAltitude").and_then(|x| x.as_f64()),
        orientation: v.get("Orientation").and_then(|x| {
            x.as_u64()
                .map(|n| n.to_string())
                .or_else(|| x.as_str().map(str::to_string))
        }),
        exif_image_width: v.get("ImageWidth").and_then(|x| x.as_i64()).map(|n| n as i32),
        exif_image_height: v.get("ImageHeight").and_then(|x| x.as_i64()).map(|n| n as i32),
        description: v
            .get("Description")
            .or_else(|| v.get("ImageDescription"))
            .and_then(|x| x.as_str())
            .map(str::to_string),
        rating: v.get("Rating").and_then(|x| x.as_i64()).map(|n| n as i16),
        live_photo_cid: v
            .get("ContentIdentifier")
            .or_else(|| v.get("MediaGroupUUID"))
            .and_then(|x| x.as_str())
            .map(str::to_string),
        projection_type: v
            .get("ProjectionType")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        profile_description: v
            .get("ProfileDescription")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        colorspace: v
            .get("ColorSpace")
            .and_then(|x| x.as_str())
            .map(str::to_string),
        ..Default::default()
    };
    if let Some(dt) = v.get("DateTimeOriginal").and_then(|x| x.as_str()) {
        m.date_time_original = parse_xmp_datetime(dt);
    }
    if let Some(dt) = v.get("ModifyDate").and_then(|x| x.as_str()) {
        m.modify_date = parse_xmp_datetime(dt);
    }
    if let Some(arr) = v.get("Subject").or_else(|| v.get("Keywords")).and_then(|x| x.as_array()) {
        m.tags = arr
            .iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect();
    }
    m
}

// ---------- Composite Metadata Extractor ----------

#[derive(Debug, Clone)]
pub struct CompositeMetadataExtractor {
    exif: KamadakExifExtractor,
    exiftool: Option<ExiftoolSubprocessExtractor>,
}

impl CompositeMetadataExtractor {
    pub fn new(timeouts: TimeoutPolicy, enable_exiftool: bool) -> Self {
        Self {
            exif: KamadakExifExtractor,
            exiftool: if enable_exiftool {
                Some(ExiftoolSubprocessExtractor::discover(timeouts))
            } else {
                None
            },
        }
    }

    pub fn with_exiftool(exiftool: ExiftoolSubprocessExtractor) -> Self {
        Self {
            exif: KamadakExifExtractor,
            exiftool: Some(exiftool),
        }
    }
}

#[async_trait]
impl MetadataExtractor for CompositeMetadataExtractor {
    async fn extract(
        &self,
        path: Option<&Path>,
        bytes: Option<&[u8]>,
    ) -> ApiResult<ExtractedMetadata> {
        let mut meta = self.exif.extract(path, bytes).await?;

        if let Some(p) = path {
            let sidecar = sidecar_path_for(p);
            if let Some(xmp) = read_xmp_sidecar(&sidecar).await? {
                meta.apply_xmp_sidecar(xmp);
            }
            if let Some(ref et) = self.exiftool
                && let Some(et_meta) = et.extract_file(p).await?
            {
                meta.merge_missing_from(et_meta);
            }
        }

        Ok(meta)
    }
}

/// Upsert extracted metadata into `asset_exif`, preserving any properties listed in `locked_properties`.
pub async fn persist_asset_exif(
    db: &Db,
    asset_id: AssetId,
    meta: &ExtractedMetadata,
    file_size_in_bytes: Option<i64>,
) -> ApiResult<()> {
    let tags_opt: Option<&[String]> = if meta.tags.is_empty() {
        None
    } else {
        Some(&meta.tags)
    };
    sqlx::query(
        "INSERT INTO asset_exif (
            asset_id, make, model, lens_model, exif_image_width, exif_image_height,
            file_size_in_bytes, orientation, date_time_original, modify_date,
            f_number, focal_length, iso, exposure_time, latitude, longitude, altitude,
            description, live_photo_cid, time_zone, projection_type, profile_description,
            colorspace, bits_per_sample, rating, tags
         ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26
         )
         ON CONFLICT (asset_id) DO UPDATE SET
            make = CASE WHEN 'make' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.make ELSE COALESCE(EXCLUDED.make, asset_exif.make) END,
            model = CASE WHEN 'model' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.model ELSE COALESCE(EXCLUDED.model, asset_exif.model) END,
            lens_model = CASE WHEN 'lensModel' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.lens_model ELSE COALESCE(EXCLUDED.lens_model, asset_exif.lens_model) END,
            exif_image_width = COALESCE(EXCLUDED.exif_image_width, asset_exif.exif_image_width),
            exif_image_height = COALESCE(EXCLUDED.exif_image_height, asset_exif.exif_image_height),
            file_size_in_bytes = COALESCE(EXCLUDED.file_size_in_bytes, asset_exif.file_size_in_bytes),
            orientation = COALESCE(EXCLUDED.orientation, asset_exif.orientation),
            date_time_original = CASE WHEN 'dateTimeOriginal' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.date_time_original ELSE COALESCE(EXCLUDED.date_time_original, asset_exif.date_time_original) END,
            modify_date = COALESCE(EXCLUDED.modify_date, asset_exif.modify_date),
            f_number = COALESCE(EXCLUDED.f_number, asset_exif.f_number),
            focal_length = COALESCE(EXCLUDED.focal_length, asset_exif.focal_length),
            iso = COALESCE(EXCLUDED.iso, asset_exif.iso),
            exposure_time = COALESCE(EXCLUDED.exposure_time, asset_exif.exposure_time),
            latitude = CASE WHEN 'latitude' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.latitude ELSE COALESCE(EXCLUDED.latitude, asset_exif.latitude) END,
            longitude = CASE WHEN 'longitude' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.longitude ELSE COALESCE(EXCLUDED.longitude, asset_exif.longitude) END,
            altitude = CASE WHEN 'altitude' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.altitude ELSE COALESCE(EXCLUDED.altitude, asset_exif.altitude) END,
            description = CASE WHEN 'description' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.description ELSE COALESCE(NULLIF(EXCLUDED.description, ''), asset_exif.description) END,
            live_photo_cid = COALESCE(EXCLUDED.live_photo_cid, asset_exif.live_photo_cid),
            time_zone = COALESCE(EXCLUDED.time_zone, asset_exif.time_zone),
            projection_type = COALESCE(EXCLUDED.projection_type, asset_exif.projection_type),
            profile_description = COALESCE(EXCLUDED.profile_description, asset_exif.profile_description),
            colorspace = COALESCE(EXCLUDED.colorspace, asset_exif.colorspace),
            bits_per_sample = COALESCE(EXCLUDED.bits_per_sample, asset_exif.bits_per_sample),
            rating = CASE WHEN 'rating' = ANY(COALESCE(asset_exif.locked_properties, '{}')) THEN asset_exif.rating ELSE COALESCE(EXCLUDED.rating, asset_exif.rating) END,
            tags = COALESCE(EXCLUDED.tags, asset_exif.tags)",
    )
    .bind(asset_id.into_inner())
    .bind(&meta.make)
    .bind(&meta.model)
    .bind(&meta.lens_model)
    .bind(meta.exif_image_width)
    .bind(meta.exif_image_height)
    .bind(file_size_in_bytes)
    .bind(&meta.orientation)
    .bind(meta.date_time_original)
    .bind(meta.modify_date)
    .bind(meta.f_number)
    .bind(meta.focal_length)
    .bind(meta.iso)
    .bind(&meta.exposure_time)
    .bind(meta.latitude)
    .bind(meta.longitude)
    .bind(meta.altitude)
    .bind(meta.description.as_deref().unwrap_or(""))
    .bind(&meta.live_photo_cid)
    .bind(&meta.time_zone)
    .bind(&meta.projection_type)
    .bind(&meta.profile_description)
    .bind(&meta.colorspace)
    .bind(meta.bits_per_sample)
    .bind(meta.rating.filter(|r| (1..=5).contains(r)))
    .bind(tags_opt)
    .execute(db.pool())
    .await?;

    Ok(())
}
