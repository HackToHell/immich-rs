use async_trait::async_trait;
use bytes::Bytes;
use exif::{In, Reader, Tag};
use fast_image_resize as fir;
use fast_image_resize::IntoImageView;
use image::codecs::jpeg::JpegEncoder;
use image::{ColorType, DynamicImage, ImageFormat, RgbImage, RgbaImage};
use immich_core::{ApiError, ApiResult};
use serde::{Deserialize, Serialize};
use std::io::Cursor;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum OutputImageFormat {
    #[default]
    Webp,
    Jpeg { quality: u8 },
    Png,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ResizeAlgorithm {
    #[default]
    Lanczos3,
    CatmullRom,
}

impl ResizeAlgorithm {
    fn to_fir_filter(self) -> fir::FilterType {
        match self {
            Self::Lanczos3 => fir::FilterType::Lanczos3,
            Self::CatmullRom => fir::FilterType::CatmullRom,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThumbnailConfig {
    pub thumbnail_size: u32,
    pub preview_size: u32,
    pub fullsize_size: u32,
    pub generate_fullsize: bool,
    pub format: OutputImageFormat,
    pub algorithm: ResizeAlgorithm,
}

impl Default for ThumbnailConfig {
    fn default() -> Self {
        Self {
            thumbnail_size: 250,
            preview_size: 1440,
            fullsize_size: 2160,
            generate_fullsize: false,
            format: OutputImageFormat::Webp,
            algorithm: ResizeAlgorithm::Lanczos3,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DecodedImage {
    pub image: DynamicImage,
    pub width: u32,
    pub height: u32,
    pub orientation: u16,
}

#[derive(Debug, Clone)]
pub struct GeneratedThumbnails {
    pub thumbnail: Bytes,
    pub preview: Bytes,
    pub fullsize: Option<Bytes>,
    pub thumbhash: Vec<u8>,
    pub dhash64: i64,
    pub width: u32,
    pub height: u32,
    pub orientation: u16,
    pub is_transparent: bool,
}

#[async_trait]
pub trait ImageDecoder: Send + Sync + 'static {
    async fn decode(&self, bytes: Bytes, orientation: Option<u16>) -> ApiResult<DecodedImage>;

    async fn resize(
        &self,
        img: &DynamicImage,
        max_dimension: u32,
        algorithm: ResizeAlgorithm,
        format: OutputImageFormat,
    ) -> ApiResult<Bytes>;

    async fn generate_thumbnails(
        &self,
        bytes: Bytes,
        orientation: Option<u16>,
        config: &ThumbnailConfig,
    ) -> ApiResult<GeneratedThumbnails>;
}

#[derive(Debug, Clone, Default)]
pub struct RustImageDecoder;

#[async_trait]
impl ImageDecoder for RustImageDecoder {
    async fn decode(&self, bytes: Bytes, orientation: Option<u16>) -> ApiResult<DecodedImage> {
        tokio::task::spawn_blocking(move || decode_and_orient(&bytes, orientation))
            .await
            .map_err(|e| ApiError::Internal(format!("image decode task panicked: {e}")))?
    }

    async fn resize(
        &self,
        img: &DynamicImage,
        max_dimension: u32,
        algorithm: ResizeAlgorithm,
        format: OutputImageFormat,
    ) -> ApiResult<Bytes> {
        let cloned = img.clone();
        tokio::task::spawn_blocking(move || {
            let resized = resize_to_max_dim(&cloned, max_dimension, algorithm)?;
            encode_image(&resized, format)
        })
        .await
        .map_err(|e| ApiError::Internal(format!("image resize task panicked: {e}")))?
    }

    async fn generate_thumbnails(
        &self,
        bytes: Bytes,
        orientation: Option<u16>,
        config: &ThumbnailConfig,
    ) -> ApiResult<GeneratedThumbnails> {
        let cfg = config.clone();
        tokio::task::spawn_blocking(move || {
            let decoded = decode_and_orient(&bytes, orientation)?;
            let is_transparent = has_alpha_channel(&decoded.image);

            let thumb_img = resize_to_max_dim(&decoded.image, cfg.thumbnail_size, cfg.algorithm)?;
            let preview_img = resize_to_max_dim(&decoded.image, cfg.preview_size, cfg.algorithm)?;
            let fullsize = if cfg.generate_fullsize {
                let full_img =
                    resize_to_max_dim(&decoded.image, cfg.fullsize_size, cfg.algorithm)?;
                Some(encode_image(&full_img, cfg.format)?)
            } else {
                None
            };

            let thumbhash = compute_thumbhash(&thumb_img)?;
            let dhash64 = compute_dhash64(&decoded.image)?;
            let thumbnail = encode_image(&thumb_img, cfg.format)?;
            let preview = encode_image(&preview_img, cfg.format)?;

            Ok(GeneratedThumbnails {
                thumbnail,
                preview,
                fullsize,
                thumbhash,
                dhash64,
                width: decoded.width,
                height: decoded.height,
                orientation: decoded.orientation,
                is_transparent,
            })
        })
        .await
        .map_err(|e| ApiError::Internal(format!("thumbnail task panicked: {e}")))?
    }
}

pub fn read_exif_orientation(bytes: &[u8]) -> Option<u16> {
    let mut cursor = Cursor::new(bytes);
    let exif = Reader::new().read_from_container(&mut cursor).ok()?;
    let field = exif.get_field(Tag::Orientation, In::PRIMARY)?;
    match field.value.get_uint(0) {
        Some(v @ 1..=8) => Some(v as u16),
        _ => None,
    }
}

pub fn apply_exif_orientation(img: DynamicImage, orientation: u16) -> DynamicImage {
    match orientation {
        2 => img.fliph(),
        3 => img.rotate180(),
        4 => img.flipv(),
        5 => img.rotate90().fliph(),
        6 => img.rotate90(),
        7 => img.rotate270().fliph(),
        8 => img.rotate270(),
        _ => img,
    }
}

pub fn decode_and_orient(bytes: &[u8], orientation: Option<u16>) -> ApiResult<DecodedImage> {
    let detected = orientation.or_else(|| read_exif_orientation(bytes)).unwrap_or(1);
    let raw = image::load_from_memory(bytes)
        .map_err(|e| ApiError::BadRequest(format!("failed to decode image: {e}")))?;
    let oriented = apply_exif_orientation(raw, detected);
    let width = oriented.width();
    let height = oriented.height();
    Ok(DecodedImage {
        image: oriented,
        width,
        height,
        orientation: detected,
    })
}

pub fn has_alpha_channel(img: &DynamicImage) -> bool {
    matches!(
        img.color(),
        ColorType::La8 | ColorType::Rgba8 | ColorType::La16 | ColorType::Rgba16 | ColorType::Rgba32F
    )
}

pub fn fit_dimensions(src_w: u32, src_h: u32, max_w: u32, max_h: u32) -> (u32, u32) {
    if src_w == 0 || src_h == 0 || max_w == 0 || max_h == 0 {
        return (1, 1);
    }
    if src_w <= max_w && src_h <= max_h {
        return (src_w, src_h);
    }
    let scale_w = max_w as f64 / src_w as f64;
    let scale_h = max_h as f64 / src_h as f64;
    let scale = scale_w.min(scale_h);
    let new_w = ((src_w as f64 * scale).round() as u32).max(1);
    let new_h = ((src_h as f64 * scale).round() as u32).max(1);
    (new_w, new_h)
}

pub fn resize_to_max_dim(
    img: &DynamicImage,
    max_dimension: u32,
    algorithm: ResizeAlgorithm,
) -> ApiResult<DynamicImage> {
    if max_dimension == 0 {
        return Err(ApiError::BadRequest("max_dimension must be > 0".into()));
    }
    let (dst_w, dst_h) = fit_dimensions(img.width(), img.height(), max_dimension, max_dimension);
    if dst_w == img.width() && dst_h == img.height() {
        return Ok(img.clone());
    }
    resize_exact_image(img, dst_w, dst_h, algorithm)
}

pub fn resize_exact_image(
    img: &DynamicImage,
    dst_w: u32,
    dst_h: u32,
    algorithm: ResizeAlgorithm,
) -> ApiResult<DynamicImage> {
    if dst_w == 0 || dst_h == 0 {
        return Err(ApiError::BadRequest("target dimensions must be > 0".into()));
    }
    let alpha = has_alpha_channel(img);
    let normalized: DynamicImage = if alpha {
        DynamicImage::ImageRgba8(img.to_rgba8())
    } else {
        DynamicImage::ImageRgb8(img.to_rgb8())
    };
    let pixel_type = normalized
        .pixel_type()
        .ok_or_else(|| ApiError::Internal("unsupported pixel type for resizer".into()))?;

    let mut dst = fir::images::Image::new(dst_w, dst_h, pixel_type);
    let mut resizer = fir::Resizer::new();
    let options = fir::ResizeOptions::new()
        .resize_alg(fir::ResizeAlg::Convolution(algorithm.to_fir_filter()))
        .use_alpha(alpha);
    resizer
        .resize(&normalized, &mut dst, Some(&options))
        .map_err(|e| ApiError::Internal(format!("fast_image_resize failed: {e}")))?;

    let raw = dst.into_vec();
    if alpha {
        let buf = RgbaImage::from_raw(dst_w, dst_h, raw)
            .ok_or_else(|| ApiError::Internal("resized rgba buffer size mismatch".into()))?;
        Ok(DynamicImage::ImageRgba8(buf))
    } else {
        let buf = RgbImage::from_raw(dst_w, dst_h, raw)
            .ok_or_else(|| ApiError::Internal("resized rgb buffer size mismatch".into()))?;
        Ok(DynamicImage::ImageRgb8(buf))
    }
}

pub fn encode_image(img: &DynamicImage, format: OutputImageFormat) -> ApiResult<Bytes> {
    let mut buf = Vec::new();
    match format {
        OutputImageFormat::Webp => {
            let rgba = img.to_rgba8();
            DynamicImage::ImageRgba8(rgba)
                .write_to(&mut Cursor::new(&mut buf), ImageFormat::WebP)
                .map_err(|e| ApiError::Internal(format!("webp encode failed: {e}")))?;
        }
        OutputImageFormat::Jpeg { quality } => {
            let rgb = img.to_rgb8();
            let q = quality.clamp(1, 100);
            let mut encoder = JpegEncoder::new_with_quality(&mut buf, q);
            encoder
                .encode_image(&rgb)
                .map_err(|e| ApiError::Internal(format!("jpeg encode failed: {e}")))?;
        }
        OutputImageFormat::Png => {
            img.write_to(&mut Cursor::new(&mut buf), ImageFormat::Png)
                .map_err(|e| ApiError::Internal(format!("png encode failed: {e}")))?;
        }
    }
    Ok(Bytes::from(buf))
}

/// Compute ThumbHash (requires image <= 100x100, automatically downscaling while preserving aspect ratio).
pub fn compute_thumbhash(img: &DynamicImage) -> ApiResult<Vec<u8>> {
    let small = resize_to_max_dim(img, 100, ResizeAlgorithm::CatmullRom)?;
    let rgba = small.to_rgba8();
    let w = rgba.width().min(100) as usize;
    let h = rgba.height().min(100) as usize;
    Ok(thumbhash::rgba_to_thumb_hash(w, h, rgba.as_raw()))
}

/// Compute 64-bit perceptual difference hash (dHash) stored as `i64` (`BIGINT` in PostgreSQL).
pub fn compute_dhash64(img: &DynamicImage) -> ApiResult<i64> {
    let gray = DynamicImage::ImageLuma8(img.to_luma8());
    let mut dst = fir::images::Image::new(9, 8, fir::PixelType::U8);
    let mut resizer = fir::Resizer::new();
    let options = fir::ResizeOptions::new()
        .resize_alg(fir::ResizeAlg::Convolution(fir::FilterType::Bilinear));
    resizer
        .resize(&gray, &mut dst, Some(&options))
        .map_err(|e| ApiError::Internal(format!("dhash resize failed: {e}")))?;

    let pixels = dst.buffer();
    let mut hash: u64 = 0;
    for y in 0..8usize {
        for x in 0..8usize {
            let left = pixels[y * 9 + x];
            let right = pixels[y * 9 + x + 1];
            if left > right {
                hash |= 1u64 << (y * 8 + x);
            }
        }
    }
    Ok(hash as i64)
}

/// Compute Hamming distance between two 64-bit perceptual difference hashes.
#[inline]
pub fn dhash_hamming_distance(a: i64, b: i64) -> u32 {
    ((a as u64) ^ (b as u64)).count_ones()
}
