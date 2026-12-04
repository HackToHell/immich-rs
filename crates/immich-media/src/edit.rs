use crate::image::decode_and_orient;
use chrono::{DateTime, Utc};
use image::{DynamicImage, Rgba, RgbaImage};
use immich_core::{ApiError, ApiResult, AssetId};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MirrorAxis {
    Horizontal,
    Vertical,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", content = "parameters", rename_all = "lowercase")]
pub enum EditOperation {
    Crop {
        x: u32,
        y: u32,
        width: u32,
        height: u32,
    },
    Rotate {
        angle: f64,
    },
    Mirror {
        axis: MirrorAxis,
    },
    Adjust {
        brightness: f32,
        contrast: f32,
        saturation: f32,
    },
}

impl EditOperation {
    pub fn action_name(&self) -> &'static str {
        match self {
            Self::Crop { .. } => "crop",
            Self::Rotate { .. } => "rotate",
            Self::Mirror { .. } => "mirror",
            Self::Adjust { .. } => "adjust",
        }
    }

    pub fn parameters_json(&self) -> ApiResult<serde_json::Value> {
        match self {
            Self::Crop { x, y, width, height } => {
                Ok(serde_json::json!({ "x": x, "y": y, "width": width, "height": height }))
            }
            Self::Rotate { angle } => Ok(serde_json::json!({ "angle": angle })),
            Self::Mirror { axis } => Ok(serde_json::json!({ "axis": axis })),
            Self::Adjust {
                brightness,
                contrast,
                saturation,
            } => Ok(serde_json::json!({
                "brightness": brightness,
                "contrast": contrast,
                "saturation": saturation
            })),
        }
    }

    pub fn from_db(action: &str, parameters: serde_json::Value) -> ApiResult<Self> {
        match action {
            "crop" => {
                #[derive(Deserialize)]
                struct P {
                    x: u32,
                    y: u32,
                    width: u32,
                    height: u32,
                }
                let p: P = serde_json::from_value(parameters)
                    .map_err(|e| ApiError::Internal(format!("invalid crop parameters: {e}")))?;
                Ok(Self::Crop {
                    x: p.x,
                    y: p.y,
                    width: p.width,
                    height: p.height,
                })
            }
            "rotate" => {
                #[derive(Deserialize)]
                struct P {
                    angle: f64,
                }
                let p: P = serde_json::from_value(parameters)
                    .map_err(|e| ApiError::Internal(format!("invalid rotate parameters: {e}")))?;
                Ok(Self::Rotate { angle: p.angle })
            }
            "mirror" => {
                #[derive(Deserialize)]
                struct P {
                    axis: MirrorAxis,
                }
                let p: P = serde_json::from_value(parameters)
                    .map_err(|e| ApiError::Internal(format!("invalid mirror parameters: {e}")))?;
                Ok(Self::Mirror { axis: p.axis })
            }
            "adjust" => {
                #[derive(Deserialize)]
                struct P {
                    #[serde(default)]
                    brightness: f32,
                    #[serde(default)]
                    contrast: f32,
                    #[serde(default)]
                    saturation: f32,
                }
                let p: P = serde_json::from_value(parameters)
                    .map_err(|e| ApiError::Internal(format!("invalid adjust parameters: {e}")))?;
                Ok(Self::Adjust {
                    brightness: p.brightness,
                    contrast: p.contrast,
                    saturation: p.saturation,
                })
            }
            other => Err(ApiError::Internal(format!("unknown edit action: {other}"))),
        }
    }

    pub fn validate(&self) -> ApiResult<()> {
        match self {
            Self::Crop { width, height, .. } => {
                if *width == 0 || *height == 0 {
                    return Err(ApiError::BadRequest(
                        "crop width and height must be > 0".into(),
                    ));
                }
            }
            Self::Rotate { angle } => {
                if !angle.is_finite() {
                    return Err(ApiError::BadRequest("rotation angle must be finite".into()));
                }
            }
            Self::Mirror { .. } => {}
            Self::Adjust {
                brightness,
                contrast,
                saturation,
            } => {
                if !brightness.is_finite() || !contrast.is_finite() || !saturation.is_finite() {
                    return Err(ApiError::BadRequest(
                        "adjustment values must be finite".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetEditRow {
    pub id: Uuid,
    pub asset_id: AssetId,
    pub operation: EditOperation,
    pub sequence: i32,
    pub updated_at: DateTime<Utc>,
    pub update_id: Uuid,
}

pub fn apply_edits(image_bytes: &[u8], ops: &[EditOperation]) -> ApiResult<DynamicImage> {
    let decoded = decode_and_orient(image_bytes, None)?;
    apply_edits_to_image(decoded.image, ops)
}

pub fn apply_edits_to_image(
    mut img: DynamicImage,
    ops: &[EditOperation],
) -> ApiResult<DynamicImage> {
    for op in ops {
        op.validate()?;
        img = match *op {
            EditOperation::Crop {
                x,
                y,
                width,
                height,
            } => {
                let end_x = x
                    .checked_add(width)
                    .ok_or_else(|| ApiError::BadRequest("crop x+width overflow".into()))?;
                let end_y = y
                    .checked_add(height)
                    .ok_or_else(|| ApiError::BadRequest("crop y+height overflow".into()))?;
                if end_x > img.width() || end_y > img.height() {
                    return Err(ApiError::BadRequest(format!(
                        "crop ({x},{y} {width}x{height}) exceeds image bounds ({}x{})",
                        img.width(),
                        img.height()
                    )));
                }
                img.crop_imm(x, y, width, height)
            }
            EditOperation::Rotate { angle } => rotate_image(img, angle),
            EditOperation::Mirror { axis } => match axis {
                MirrorAxis::Horizontal => img.fliph(),
                MirrorAxis::Vertical => img.flipv(),
            },
            EditOperation::Adjust {
                brightness,
                contrast,
                saturation,
            } => adjust_image(img, brightness, contrast, saturation),
        };
    }
    Ok(img)
}

fn rotate_image(img: DynamicImage, angle_deg: f64) -> DynamicImage {
    let norm = angle_deg.rem_euclid(360.0);
    if (norm - 0.0).abs() < 1e-4 || (norm - 360.0).abs() < 1e-4 {
        return img;
    }
    if (norm - 90.0).abs() < 1e-4 {
        return img.rotate90();
    }
    if (norm - 180.0).abs() < 1e-4 {
        return img.rotate180();
    }
    if (norm - 270.0).abs() < 1e-4 {
        return img.rotate270();
    }

    let rgba = img.to_rgba8();
    let (sw, sh) = rgba.dimensions();
    let rad = norm.to_radians();
    let cos_a = rad.cos();
    let sin_a = rad.sin();

    let dw = ((sw as f64 * cos_a.abs()) + (sh as f64 * sin_a.abs()))
        .ceil()
        .max(1.0) as u32;
    let dh = ((sw as f64 * sin_a.abs()) + (sh as f64 * cos_a.abs()))
        .ceil()
        .max(1.0) as u32;

    let scx = (sw as f64 - 1.0) / 2.0;
    let scy = (sh as f64 - 1.0) / 2.0;
    let dcx = (dw as f64 - 1.0) / 2.0;
    let dcy = (dh as f64 - 1.0) / 2.0;

    let mut out = RgbaImage::new(dw, dh);
    for dy in 0..dh {
        for dx in 0..dw {
            let rx = dx as f64 - dcx;
            let ry = dy as f64 - dcy;
            let sx = rx * cos_a + ry * sin_a + scx;
            let sy = -rx * sin_a + ry * cos_a + scy;
            if sx >= 0.0 && sx <= (sw - 1) as f64 && sy >= 0.0 && sy <= (sh - 1) as f64 {
                out.put_pixel(dx, dy, bilinear_sample(&rgba, sx, sy));
            }
        }
    }
    DynamicImage::ImageRgba8(out)
}

fn bilinear_sample(img: &RgbaImage, x: f64, y: f64) -> Rgba<u8> {
    let (w, h) = img.dimensions();
    let x0 = x.floor() as u32;
    let y0 = y.floor() as u32;
    let x1 = (x0 + 1).min(w - 1);
    let y1 = (y0 + 1).min(h - 1);
    let fx = x - x0 as f64;
    let fy = y - y0 as f64;

    let p00 = img.get_pixel(x0, y0).0;
    let p10 = img.get_pixel(x1, y0).0;
    let p01 = img.get_pixel(x0, y1).0;
    let p11 = img.get_pixel(x1, y1).0;

    let mut out = [0u8; 4];
    for c in 0..4 {
        let top = p00[c] as f64 * (1.0 - fx) + p10[c] as f64 * fx;
        let bot = p01[c] as f64 * (1.0 - fx) + p11[c] as f64 * fx;
        out[c] = (top * (1.0 - fy) + bot * fy).round().clamp(0.0, 255.0) as u8;
    }
    Rgba(out)
}

fn adjust_image(
    img: DynamicImage,
    brightness: f32,
    contrast: f32,
    saturation: f32,
) -> DynamicImage {
    let mut rgba = img.to_rgba8();
    let bright_offset = brightness * 255.0;
    let contrast_factor = (1.0 + contrast).max(0.0);
    let sat_factor = (1.0 + saturation).max(0.0);

    for pixel in rgba.pixels_mut() {
        let mut r = pixel[0] as f32 + bright_offset;
        let mut g = pixel[1] as f32 + bright_offset;
        let mut b = pixel[2] as f32 + bright_offset;

        if (contrast_factor - 1.0).abs() > f32::EPSILON {
            r = (r - 128.0) * contrast_factor + 128.0;
            g = (g - 128.0) * contrast_factor + 128.0;
            b = (b - 128.0) * contrast_factor + 128.0;
        }

        if (sat_factor - 1.0).abs() > f32::EPSILON {
            let luma = 0.2126 * r + 0.7152 * g + 0.0722 * b;
            r = luma + (r - luma) * sat_factor;
            g = luma + (g - luma) * sat_factor;
            b = luma + (b - luma) * sat_factor;
        }

        pixel[0] = r.round().clamp(0.0, 255.0) as u8;
        pixel[1] = g.round().clamp(0.0, 255.0) as u8;
        pixel[2] = b.round().clamp(0.0, 255.0) as u8;
    }

    DynamicImage::ImageRgba8(rgba)
}

pub async fn get_asset_edits(db: &Db, asset_id: AssetId) -> ApiResult<Vec<EditOperation>> {
    let rows = sqlx::query(
        "SELECT action, parameters FROM asset_edits WHERE asset_id = $1 ORDER BY sequence ASC",
    )
    .bind(asset_id.into_inner())
    .fetch_all(db.pool())
    .await?;

    let mut ops = Vec::with_capacity(rows.len());
    for row in rows {
        let action: String = row.try_get("action")?;
        let params: serde_json::Value = row.try_get("parameters")?;
        ops.push(EditOperation::from_db(&action, params)?);
    }
    Ok(ops)
}

pub async fn save_asset_edits(
    db: &Db,
    asset_id: AssetId,
    ops: &[EditOperation],
) -> ApiResult<Vec<AssetEditRow>> {
    for op in ops {
        op.validate()?;
    }

    let mut tx = db.begin().await?;
    let aid = asset_id.into_inner();

    sqlx::query("DELETE FROM asset_edits WHERE asset_id = $1")
        .bind(aid)
        .execute(tx.as_conn())
        .await?;

    let mut saved = Vec::with_capacity(ops.len());
    for (idx, op) in ops.iter().enumerate() {
        let params = op.parameters_json()?;
        let row = sqlx::query(
            "INSERT INTO asset_edits (asset_id, action, parameters, sequence)
             VALUES ($1, $2, $3, $4)
             RETURNING id, updated_at, update_id",
        )
        .bind(aid)
        .bind(op.action_name())
        .bind(params)
        .bind(idx as i32)
        .fetch_one(tx.as_conn())
        .await?;

        saved.push(AssetEditRow {
            id: row.try_get("id")?,
            asset_id,
            operation: op.clone(),
            sequence: idx as i32,
            updated_at: row.try_get("updated_at")?,
            update_id: row.try_get("update_id")?,
        });
    }

    let is_edited = !ops.is_empty();
    let res = sqlx::query("UPDATE assets SET is_edited = $2 WHERE id = $1")
        .bind(aid)
        .bind(is_edited)
        .execute(tx.as_conn())
        .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound(format!("asset {asset_id} not found")));
    }

    tx.commit().await?;
    Ok(saved)
}

pub async fn delete_asset_edits(db: &Db, asset_id: AssetId) -> ApiResult<()> {
    let mut tx = db.begin().await?;
    let aid = asset_id.into_inner();

    sqlx::query("DELETE FROM asset_edits WHERE asset_id = $1")
        .bind(aid)
        .execute(tx.as_conn())
        .await?;

    let res = sqlx::query("UPDATE assets SET is_edited = false WHERE id = $1")
        .bind(aid)
        .execute(tx.as_conn())
        .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound(format!("asset {asset_id} not found")));
    }

    tx.commit().await?;
    Ok(())
}
