//! Peak live memory model for `libheif 1.23.7` image decoding and pooled row copy.
//!
//! `libheif` pads every plane to at least 64×64 pixels, aligns strides to 16 bytes, adds a
//! 64-byte cache-set offset on 512-byte stride multiples, and keeps multiple intermediate images
//! live across transformations (`irot`/`imir`/`clap`), auxiliary alpha scaling, and multi-step
//! color conversion. This module computes a tight upper bound across all four decode phases so
//! `media`'s request budget and `libheif`'s `SecurityLimits` enforce the same cap.

use image::ColorType;
use libheif_rs::{AuxiliaryImagesFilter, Chroma, ColorSpace, HeifContext, ImageHandle};

/// Tile-decoding thread cap configured on `HeifContext` and assumed by grid peak modeling.
pub(super) const MAX_GRID_DECODING_THREADS: usize = 4;

/// Maximum nesting depth when resolving derived `dimg` item chains (`grid`/`iovl`/`iden`).
const MAX_DERIVED_DEPTH: usize = 16;

/// Stack capacity for derived-type and `dimg` reference metadata before spilling to the heap.
const INLINE_DERIVED_ITEMS: usize = 8;

/// Stack capacity for `iinf` item IDs and resolver cache entries before spilling to the heap.
const INLINE_META_ITEMS: usize = 16;

/// Geometry and sample layout of a single HEIF image item (primary or auxiliary alpha).
#[derive(Clone, Copy)]
pub(in super::super) struct HeifItemLayout {
    /// Pre-transform coded (`ispe`) dimensions (or output dimensions when `ispe` is absent).
    pub(in super::super) coded_dims: (u32, u32),
    /// Post-transform (`irot`/`imir`/`clap`) output dimensions.
    pub(in super::super) out_dims: (u32, u32),
    pub(in super::super) color_space: ColorSpace,
    pub(in super::super) luma_bpp: usize,
    pub(in super::super) chroma_bpp: usize,
}

impl HeifItemLayout {
    /// Largest per-component sample storage size in bytes (1 for 8-bit, 2 for 10/12-bit).
    fn sample_bpp(self) -> usize {
        self.luma_bpp.max(self.chroma_bpp)
    }

    /// Largest `libheif` plane allocation across both orientations of coded and output sizes, so
    /// `clap` before 90°/270° `irot` (and vice versa) never undercounts a swapped stride bump.
    fn max_oriented_plane_bytes(self, bpp: usize) -> usize {
        plane_max_orient(self.coded_dims.0, self.coded_dims.1, bpp).max(plane_max_orient(
            self.out_dims.0,
            self.out_dims.1,
            bpp,
        ))
    }
}

/// Primary and optional auxiliary alpha layout for `estimate_peak_decode_bytes_for_layout`.
#[derive(Clone, Copy)]
pub(in super::super) struct HeifPeakLayout {
    pub(in super::super) primary: HeifItemLayout,
    pub(in super::super) color_type: ColorType,
    pub(in super::super) has_alpha: bool,
    /// Layout of the separate `auxl` alpha item when present; `None` when alpha is absent or
    /// embedded in the primary image.
    pub(in super::super) alpha: Option<HeifItemLayout>,
    /// Upper bound on coded-item `DataExtent` input buffers tracked against `max_total_memory`
    /// while `HeifContext` is live (`codecs/decoder.cc:82`); bounded by the container byte length.
    pub(in super::super) coded_item_bytes: usize,
}

/// Breakdown of peak live memory across native `libheif` decoding and pooled row copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) struct HeifPeakEstimate {
    /// Peak live pixel-plane bytes inside `LibHeif::decode` (excluding `DataExtent` buffers).
    pub(in super::super) pixel_decode_bytes: usize,
    /// Peak live `libheif`-tracked bytes inside `LibHeif::decode` (`pixel_decode_bytes` plus
    /// `coded_item_bytes`).
    pub(super) native_decode_bytes: usize,
    /// Peak live bytes during the pooled row copy: `libheif` output plane + pooled destination
    /// capacity (`pooled_destination_charge`) + `coded_item_bytes`, since `HeifContext` stays
    /// alive until `img` is dropped.
    pub(in super::super) copy_phase_bytes: usize,
    /// `SecurityLimits::max_image_size_pixels` cap for `LibHeif::decode`: the larger of
    /// `pixel_decode_bytes` (each decoded pixel takes at least one tracked byte) and the total
    /// distinct coded pixels of derived tiles/items, so every distinct tile is admitted.
    pub(in super::super) max_image_size_pixels: u64,
}

impl HeifPeakEstimate {
    /// Overall peak live bytes across native decoding and pooled row copy.
    pub(in super::super) fn peak_bytes(self) -> usize {
        self.native_decode_bytes.max(self.copy_phase_bytes)
    }
}

/// Result of one `ImageItem::decode_image` pass (primary or auxiliary alpha).
#[derive(Clone, Copy)]
struct ItemTransformPeak {
    coded_bytes: usize,
    post_transform_bytes: usize,
    peak_bytes: usize,
    post_channels: usize,
}

/// Exact byte allocation of a single `libheif` `ComponentStorage` plane
/// (`libheif/image/pixelimage.cc`: `rounded_size`, 16-byte stride alignment,
/// 512-byte stride cache-set offset, and 15-byte alignment slack).
pub(in super::super) fn libheif_plane_alloc_bytes(
    width: u32,
    height: u32,
    bytes_per_pixel: usize,
) -> usize {
    const ALIGNMENT: usize = 16;
    let mem_w = ((width as usize).saturating_add(1) & !1).max(64);
    let mem_h = ((height as usize).saturating_add(1) & !1).max(64);
    let mut stride = mem_w
        .saturating_mul(bytes_per_pixel)
        .saturating_add(ALIGNMENT - 1)
        & !(ALIGNMENT - 1);
    if stride.is_multiple_of(512) {
        stride = stride.saturating_add(64);
    }
    mem_h.saturating_mul(stride).saturating_add(ALIGNMENT - 1)
}

/// Largest `libheif` plane allocation across both `(w, h)` and swapped `(h, w)` orientations.
fn plane_max_orient(w: u32, h: u32, bpp: usize) -> usize {
    libheif_plane_alloc_bytes(w, h, bpp).max(libheif_plane_alloc_bytes(h, w, bpp))
}

/// Largest `libheif` plane allocation across planar `channels` or a single interleaved plane.
fn rgb_or_interleaved_bytes(w: u32, h: u32, channels: usize, bpp: usize) -> usize {
    libheif_plane_alloc_bytes(w, h, bpp)
        .saturating_mul(channels)
        .max(libheif_plane_alloc_bytes(
            w,
            h,
            bpp.saturating_mul(channels),
        ))
}

/// Computes transform peak for subsampled YCbCr (`4:2:0` or `4:2:2`), where an even-origin
/// `clap` before `irot` can hold `decodingResult` (coded), a subsampled crop, `converted_444`,
/// and `rotated_444` simultaneously.
fn subsampled_ycbcr_transform_peak(
    item: HeifItemLayout,
    coded_chroma_dims: (u32, u32),
    subsampled_chroma: usize,
) -> ItemTransformPeak {
    let (coded_w, coded_h) = item.coded_dims;
    let (out_w, out_h) = item.out_dims;
    let sample_bpp = item.sample_bpp();

    let coded_bytes = libheif_plane_alloc_bytes(coded_w, coded_h, item.luma_bpp).saturating_add(
        libheif_plane_alloc_bytes(coded_chroma_dims.0, coded_chroma_dims.1, item.chroma_bpp)
            .saturating_mul(2),
    );
    let post_transform_bytes =
        libheif_plane_alloc_bytes(out_w, out_h, sample_bpp).saturating_mul(3);
    let subsampled_pre_or_post = item
        .max_oriented_plane_bytes(item.luma_bpp)
        .saturating_add(subsampled_chroma.saturating_mul(2));
    let full_444 = item.max_oriented_plane_bytes(sample_bpp).saturating_mul(3);
    let peak_bytes = coded_bytes
        .saturating_add(subsampled_pre_or_post)
        .saturating_add(full_444.saturating_mul(2));
    ItemTransformPeak {
        coded_bytes,
        post_transform_bytes,
        peak_bytes,
        post_channels: 3,
    }
}

/// Computes peak live pixel bytes for one `ImageItem::decode_image` pass.
///
/// In `libheif 1.23.7` (`image_item.cc:1370-1478`), `decodingResult` keeps the initial coded
/// image alive across the entire transformation loop while `img` and the next transform output
/// (plus any `4:4:4` upsampling copy for subsampled YCbCr) are simultaneously live.
fn item_transform_peak(item: HeifItemLayout, embedded_alpha: bool) -> ItemTransformPeak {
    let (coded_w, coded_h) = item.coded_dims;
    let (out_w, out_h) = item.out_dims;
    let sample_bpp = item.sample_bpp();

    match item.color_space {
        ColorSpace::Monochrome => {
            let coded_bytes = libheif_plane_alloc_bytes(coded_w, coded_h, item.luma_bpp);
            let post_transform_bytes = libheif_plane_alloc_bytes(out_w, out_h, item.luma_bpp);
            let peak_bytes = coded_bytes.saturating_add(
                item.max_oriented_plane_bytes(item.luma_bpp)
                    .saturating_mul(2),
            );
            ItemTransformPeak {
                coded_bytes,
                post_transform_bytes,
                peak_bytes,
                post_channels: 1,
            }
        }
        ColorSpace::YCbCr(Chroma::C420) => {
            let coded_chroma = (coded_w.div_ceil(2), coded_h.div_ceil(2));
            let subsampled_chroma =
                plane_max_orient(coded_chroma.0, coded_chroma.1, item.chroma_bpp).max(
                    plane_max_orient(out_w.div_ceil(2), out_h.div_ceil(2), item.chroma_bpp),
                );
            subsampled_ycbcr_transform_peak(item, coded_chroma, subsampled_chroma)
        }
        ColorSpace::YCbCr(Chroma::C422) => {
            let coded_chroma = (coded_w.div_ceil(2), coded_h);
            let subsampled_chroma = plane_max_orient(coded_w.div_ceil(2), coded_h, item.chroma_bpp)
                .max(plane_max_orient(
                    coded_w,
                    coded_h.div_ceil(2),
                    item.chroma_bpp,
                ))
                .max(plane_max_orient(out_w.div_ceil(2), out_h, item.chroma_bpp))
                .max(plane_max_orient(out_w, out_h.div_ceil(2), item.chroma_bpp));
            subsampled_ycbcr_transform_peak(item, coded_chroma, subsampled_chroma)
        }
        ColorSpace::YCbCr(Chroma::C444) => {
            let coded_bytes = libheif_plane_alloc_bytes(coded_w, coded_h, item.luma_bpp)
                .saturating_add(
                    libheif_plane_alloc_bytes(coded_w, coded_h, item.chroma_bpp).saturating_mul(2),
                );
            let post_transform_bytes = libheif_plane_alloc_bytes(out_w, out_h, item.luma_bpp)
                .saturating_add(
                    libheif_plane_alloc_bytes(out_w, out_h, item.chroma_bpp).saturating_mul(2),
                );
            let one_copy = item.max_oriented_plane_bytes(item.luma_bpp).saturating_add(
                item.max_oriented_plane_bytes(item.chroma_bpp)
                    .saturating_mul(2),
            );
            let peak_bytes = coded_bytes.saturating_add(one_copy.saturating_mul(2));
            ItemTransformPeak {
                coded_bytes,
                post_transform_bytes,
                peak_bytes,
                post_channels: 3,
            }
        }
        ColorSpace::Rgb(_) => {
            let channels = if embedded_alpha { 4 } else { 3 };
            let coded_bytes = rgb_or_interleaved_bytes(coded_w, coded_h, channels, sample_bpp);
            let post_transform_bytes = rgb_or_interleaved_bytes(out_w, out_h, channels, sample_bpp);
            let one_copy = item
                .max_oriented_plane_bytes(sample_bpp)
                .saturating_mul(channels)
                .max(item.max_oriented_plane_bytes(sample_bpp.saturating_mul(channels)));
            let peak_bytes = coded_bytes.saturating_add(one_copy.saturating_mul(2));
            ItemTransformPeak {
                coded_bytes,
                post_transform_bytes,
                peak_bytes,
                post_channels: channels,
            }
        }
        _ => {
            let coded_bytes = rgb_or_interleaved_bytes(coded_w, coded_h, 3, sample_bpp);
            let post_transform_bytes =
                libheif_plane_alloc_bytes(out_w, out_h, sample_bpp).saturating_mul(3);
            let one_copy = item
                .max_oriented_plane_bytes(sample_bpp)
                .saturating_mul(3)
                .max(item.max_oriented_plane_bytes(sample_bpp.saturating_mul(3)));
            let peak_bytes = coded_bytes.saturating_add(one_copy.saturating_mul(3));
            ItemTransformPeak {
                coded_bytes,
                post_transform_bytes,
                peak_bytes,
                post_channels: 3,
            }
        }
    }
}

/// Phase 2: auxiliary alpha decode/transform/scale while primary's `decodingResult` and
/// post-transform `img` remain live (`image_item.cc:1488-1555`). When the alpha item is itself
/// derived (`grid`/`iovl`/`iden`), its decode peak runs while the primary planes stay live.
fn alpha_phase_peak(
    primary: HeifItemLayout,
    primary_peak: ItemTransformPeak,
    has_alpha: bool,
    alpha: Option<HeifItemLayout>,
    alpha_derived_peak: Option<usize>,
) -> (usize, usize) {
    if !has_alpha {
        return (0, 0);
    }
    let (out_w, out_h) = primary.out_dims;
    let alpha_item = alpha.unwrap_or(HeifItemLayout {
        color_space: ColorSpace::Monochrome,
        ..primary
    });
    let alpha_bpp = alpha_item.sample_bpp();
    let alpha_transform = item_transform_peak(alpha_item, false);
    let scaled_alpha = match alpha_item.color_space {
        ColorSpace::Rgb(_) => {
            rgb_or_interleaved_bytes(out_w, out_h, alpha_transform.post_channels, alpha_bpp)
        }
        _ => libheif_plane_alloc_bytes(out_w, out_h, alpha_bpp)
            .saturating_mul(alpha_transform.post_channels),
    };
    let alpha_scale_peak = alpha_transform
        .post_transform_bytes
        .saturating_add(scaled_alpha);
    let alpha_decode_peak = alpha_transform
        .peak_bytes
        .max(alpha_scale_peak)
        .max(alpha_derived_peak.unwrap_or(0));
    let phase_peak = primary_peak
        .coded_bytes
        .saturating_add(primary_peak.post_transform_bytes)
        .saturating_add(alpha_decode_peak);
    (phase_peak, alpha_bpp)
}

/// Phase 3: `ColorConversionPipeline::convert_image` keeps its post-transform input live while
/// each pipeline step holds both its `in` and `out` images simultaneously.
fn conversion_phase_peak(
    layout: HeifPeakLayout,
    primary_post_bytes: usize,
    alpha_bpp: usize,
    out_bpp: usize,
    libheif_output_bytes: usize,
) -> usize {
    let primary = layout.primary;
    let (out_w, out_h) = primary.out_dims;
    let pipeline_bpp = primary.sample_bpp().max(alpha_bpp);
    let post_transform_input_bytes = if layout.has_alpha {
        match primary.color_space {
            ColorSpace::Rgb(_) => rgb_or_interleaved_bytes(out_w, out_h, 4, pipeline_bpp),
            _ => primary_post_bytes
                .saturating_add(libheif_plane_alloc_bytes(out_w, out_h, alpha_bpp)),
        }
    } else {
        primary_post_bytes
    };

    if pipeline_bpp > 1 {
        let hdr_planar =
            libheif_plane_alloc_bytes(out_w, out_h, pipeline_bpp).saturating_mul(out_bpp);
        post_transform_input_bytes
            .saturating_add(hdr_planar)
            .saturating_add(hdr_planar.max(libheif_output_bytes))
    } else if matches!(primary.color_space, ColorSpace::Monochrome) && !layout.has_alpha {
        post_transform_input_bytes.saturating_add(libheif_output_bytes)
    } else {
        let sdr_planar = libheif_plane_alloc_bytes(out_w, out_h, 1).saturating_mul(out_bpp);
        post_transform_input_bytes
            .saturating_add(sdr_planar)
            .saturating_add(sdr_planar.max(libheif_output_bytes))
    }
}

/// Estimates peak live pixel-buffer bytes during `decode_into_pool` across all four phases:
///
/// 1. Primary image transformations (`irot`/`imir`/`clap` in `ImageItem::decode_image`, before
///    alpha attachment), including `decodingResult` retention and pre-crop `4:4:4` upsampling
///    across both coded and output orientations.
/// 2. Alpha auxiliary image decode/transform/scale using the alpha item's own handle layout
///    alongside the live primary images.
/// 3. Multi-step `ColorConversionPipeline::convert_image` (post-transform input + step `in` +
///    step `out` or final `libheif` output plane).
/// 4. Pooled row copy after `LibHeif::decode` releases its source and intermediate images.
///
/// `decode_into_pool_with_limits` enforces this estimate as a decode-time backstop on both
/// `SecurityLimits::max_image_size_pixels` (from `pixel_decode_bytes`, refusing oversized items
/// or grid tiles at `ispe`/coded-size checks before the codec allocates) and
/// `SecurityLimits::max_total_memory` (from `native_decode_bytes`, capping `libheif`'s own
/// tracked `DataExtent` and pixel-plane allocations).
pub(in super::super) fn estimate_peak_decode_bytes_for_layout(
    layout: HeifPeakLayout,
) -> HeifPeakEstimate {
    let (out_w, out_h) = layout.primary.out_dims;
    let out_bpp = usize::from(layout.color_type.bytes_per_pixel());

    let destination_bytes = (out_w as usize)
        .saturating_mul(out_h as usize)
        .saturating_mul(out_bpp);
    let destination_bytes = pooled_destination_charge(destination_bytes);
    let libheif_output_bytes = libheif_plane_alloc_bytes(out_w, out_h, out_bpp);

    let embedded_alpha = layout.has_alpha && layout.alpha.is_none();
    let primary_peak = item_transform_peak(layout.primary, embedded_alpha);
    let (alpha_bytes, alpha_bpp) = alpha_phase_peak(
        layout.primary,
        primary_peak,
        layout.has_alpha,
        layout.alpha,
        None,
    );
    let conversion_bytes = conversion_phase_peak(
        layout,
        primary_peak.post_transform_bytes,
        alpha_bpp,
        out_bpp,
        libheif_output_bytes,
    );

    // Phase 4: pooled row copy after `LibHeif::decode` drops source and intermediate planes;
    // `HeifContext` (and its cached `DataExtent` input buffer) stays alive until `img` is dropped.
    let copy_phase_bytes = libheif_output_bytes
        .saturating_add(destination_bytes)
        .saturating_add(layout.coded_item_bytes);

    let pixel_decode_bytes = primary_peak
        .peak_bytes
        .max(alpha_bytes)
        .max(conversion_bytes);
    let native_decode_bytes = pixel_decode_bytes.saturating_add(layout.coded_item_bytes);
    HeifPeakEstimate {
        pixel_decode_bytes,
        native_decode_bytes,
        copy_phase_bytes,
        max_image_size_pixels: u64::try_from(pixel_decode_bytes).unwrap_or(u64::MAX),
    }
}

/// Bytes the pooled destination can hold while the row copy runs: the pool rounds a take up to
/// its size class, and above the top class it may hand out the waiting buffer (up to `BOUND`),
/// whose capacity `take_over` has already subtracted from the pool's idle accounting.
pub(in super::super) fn pooled_destination_charge(len: usize) -> usize {
    if len > crate::buffer_pool::LARGEST {
        len.max(crate::buffer_pool::BOUND)
    } else {
        crate::buffer_pool::allocation_capacity(len)
    }
}

/// Extracts pre/post-transform dimensions and sample depths from an `ImageHandle`.
fn item_layout_from_handle(handle: &ImageHandle, color_space: ColorSpace) -> HeifItemLayout {
    let out_w = handle.width();
    let out_h = handle.height();
    let coded_dims = match (
        u32::try_from(handle.ispe_width()).ok().filter(|&w| w > 0),
        u32::try_from(handle.ispe_height()).ok().filter(|&h| h > 0),
    ) {
        (Some(iw), Some(ih))
            if u64::from(iw).saturating_mul(u64::from(ih))
                >= u64::from(out_w).saturating_mul(u64::from(out_h)) =>
        {
            (iw, ih)
        }
        _ => (out_w, out_h),
    };
    let sample_bytes = |bits: u8| usize::from(bits.max(8)).div_ceil(8);
    HeifItemLayout {
        coded_dims,
        out_dims: (out_w, out_h),
        color_space,
        luma_bpp: sample_bytes(handle.luma_bits_per_pixel()),
        chroma_bpp: sample_bytes(handle.chroma_bits_per_pixel()),
    }
}

/// Finds the auxiliary alpha `ImageHandle` attached to `image_handle`, if any.
fn find_alpha_handle(image_handle: &ImageHandle) -> Option<ImageHandle> {
    if !image_handle.has_alpha_channel() {
        return None;
    }
    let non_alpha_ids: Vec<_> = image_handle
        .auxiliary_images(AuxiliaryImagesFilter::OMIT_ALPHA)
        .into_iter()
        .map(|h| h.item_id())
        .collect();
    // `libheif/context.cc:955` overwrites `m_alpha_channel` with the last matching alpha aux item.
    image_handle
        .auxiliary_images(None)
        .into_iter()
        .rfind(|h| !non_alpha_ids.contains(&h.item_id()))
}

/// Coded (or transformed) pixel count of a single item layout.
fn layout_coded_pixels(layout: HeifItemLayout) -> u64 {
    let coded = u64::from(layout.coded_dims.0).saturating_mul(u64::from(layout.coded_dims.1));
    let out = u64::from(layout.out_dims.0).saturating_mul(u64::from(layout.out_dims.1));
    coded.max(out)
}

/// Decodes the next ISOBMFF box header from `input`, returning `(box_type, payload, rest)`.
fn next_isobmff_box(input: &[u8]) -> Option<([u8; 4], &[u8], &[u8])> {
    if input.len() < 8 {
        return None;
    }
    let raw_size = u32::from_be_bytes([input[0], input[1], input[2], input[3]]);
    let box_type = [input[4], input[5], input[6], input[7]];
    let (header_len, total_len) = match raw_size {
        0 => (8usize, input.len()),
        1 => {
            if input.len() < 16 {
                return None;
            }
            let large_size = u64::from_be_bytes([
                input[8], input[9], input[10], input[11], input[12], input[13], input[14],
                input[15],
            ]);
            let total = usize::try_from(large_size).ok()?;
            (16usize, total)
        }
        size => (8usize, size as usize),
    };
    if total_len < header_len || total_len > input.len() {
        return None;
    }
    Some((box_type, &input[header_len..total_len], &input[total_len..]))
}

fn read_be_u16(bytes: &[u8], offset: usize) -> Option<u16> {
    let slice = bytes.get(offset..offset + 2)?;
    Some(u16::from_be_bytes([slice[0], slice[1]]))
}

fn read_be_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let slice = bytes.get(offset..offset + 4)?;
    Some(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_item_id(bytes: &[u8], offset: usize, id_size: usize) -> Option<u32> {
    match id_size {
        2 => read_be_u16(bytes, offset).map(u32::from),
        4 => read_be_u32(bytes, offset),
        _ => None,
    }
}

/// Inline-first buffer that avoids heap allocations for typical container metadata while
/// allocating an exact pre-accounted `Vec` when a pathological container exceeds `N`.
enum ScratchList<T: Copy, const N: usize> {
    Inline { len: usize, buf: [T; N] },
    Heap(Vec<T>),
}

impl<T: Copy, const N: usize> ScratchList<T, N> {
    fn with_exact_capacity(cap: usize, fill: T) -> Self {
        if cap <= N {
            Self::Inline {
                len: 0,
                buf: [fill; N],
            }
        } else {
            Self::Heap(Vec::with_capacity(cap))
        }
    }

    fn filled(len: usize, fill: T) -> Self {
        if len <= N {
            Self::Inline {
                len,
                buf: [fill; N],
            }
        } else {
            Self::Heap(vec![fill; len])
        }
    }

    fn push(&mut self, value: T) {
        match self {
            Self::Inline { len, buf } => {
                if let Some(slot) = buf.get_mut(*len) {
                    *slot = value;
                    *len += 1;
                } else {
                    let mut vec = Vec::with_capacity(buf.len().saturating_add(1));
                    vec.extend_from_slice(&buf[..*len]);
                    vec.push(value);
                    *self = Self::Heap(vec);
                }
            }
            Self::Heap(vec) => vec.push(value),
        }
    }

    fn truncate(&mut self, new_len: usize) {
        match self {
            Self::Inline { len, .. } => *len = (*len).min(new_len),
            Self::Heap(vec) => vec.truncate(new_len),
        }
    }

    fn as_slice(&self) -> &[T] {
        match self {
            Self::Inline { len, buf } => &buf[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    fn as_mut_slice(&mut self) -> &mut [T] {
        match self {
            Self::Inline { len, buf } => &mut buf[..*len],
            Self::Heap(vec) => vec.as_mut_slice(),
        }
    }
}

#[derive(Clone, Copy)]
enum DerivedKind {
    Grid,
    Iovl,
    Iden,
}

impl DerivedKind {
    fn from_fourcc(fourcc: [u8; 4]) -> Option<Self> {
        match &fourcc {
            b"grid" => Some(Self::Grid),
            b"iovl" => Some(Self::Iovl),
            b"iden" => Some(Self::Iden),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
struct DerivedTypeEntry {
    item_id: u32,
    kind: DerivedKind,
}

#[derive(Clone, Copy)]
struct DimgRefSlice<'a> {
    from_id: u32,
    id_size: u8,
    raw_ids: &'a [u8],
}

#[derive(Default)]
struct MetaCounts {
    infe_items: usize,
    derived_types: usize,
    dimg_boxes: usize,
}

/// Scans top-level ISOBMFF boxes to locate the `meta` container's child boxes slice.
fn meta_children_slice(bytes: &[u8]) -> Option<&[u8]> {
    let mut cursor = bytes;
    while let Some((box_type, payload, rest)) = next_isobmff_box(cursor) {
        if box_type == *b"meta" {
            // `meta` is a `FullBox` (version 0 + 3-byte flags).
            return (payload.len() >= 4 && payload[0] == 0).then(|| &payload[4..]);
        }
        cursor = rest;
    }
    None
}

/// Walks ISOBMFF `meta` -> (`iinf`, `iref` `dimg`) without allocating, invoking callbacks for
/// every `infe` item and every non-empty `dimg` reference slice.
fn visit_derived_meta_boxes<'a>(
    bytes: &'a [u8],
    mut on_infe: impl FnMut(u32, Option<DerivedKind>),
    mut on_dimg: impl FnMut(DimgRefSlice<'a>),
) {
    let Some(mut meta_cursor) = meta_children_slice(bytes) else {
        return;
    };
    while let Some((box_type, payload, rest)) = next_isobmff_box(meta_cursor) {
        if box_type == *b"iinf" && payload.len() >= 6 {
            let version = payload[0];
            let count_and_entries = if version == 0 {
                read_be_u16(payload, 4).map(|c| (usize::from(c), &payload[6..]))
            } else {
                read_be_u32(payload, 4).map(|c| (c as usize, &payload[8..]))
            };
            if let Some((count, mut entries)) = count_and_entries {
                for _ in 0..count.min(entries.len()) {
                    let Some((entry_type, entry_payload, next_entries)) = next_isobmff_box(entries)
                    else {
                        break;
                    };
                    if entry_type == *b"infe" && entry_payload.len() >= 8 {
                        match entry_payload[0] {
                            0 | 1 => {
                                if let Some(id) = read_be_u16(entry_payload, 4) {
                                    on_infe(u32::from(id), None);
                                }
                            }
                            2 if entry_payload.len() >= 12 => {
                                if let Some(id) = read_be_u16(entry_payload, 4) {
                                    let kind = DerivedKind::from_fourcc([
                                        entry_payload[8],
                                        entry_payload[9],
                                        entry_payload[10],
                                        entry_payload[11],
                                    ]);
                                    on_infe(u32::from(id), kind);
                                }
                            }
                            3 if entry_payload.len() >= 14 => {
                                if let Some(id) = read_be_u32(entry_payload, 4) {
                                    let kind = DerivedKind::from_fourcc([
                                        entry_payload[10],
                                        entry_payload[11],
                                        entry_payload[12],
                                        entry_payload[13],
                                    ]);
                                    on_infe(id, kind);
                                }
                            }
                            _ => {}
                        }
                    }
                    entries = next_entries;
                }
            }
        } else if box_type == *b"iref" && payload.len() >= 4 {
            let id_size = match payload[0] {
                0 => 2usize,
                1 => 4usize,
                _ => return,
            };
            let mut ref_cursor = &payload[4..];
            while let Some((ref_type, ref_payload, next_refs)) = next_isobmff_box(ref_cursor) {
                if ref_type == *b"dimg" {
                    if let (Some(from_id), Some(ref_count)) = (
                        read_item_id(ref_payload, 0, id_size),
                        read_be_u16(ref_payload, id_size),
                    ) {
                        let ref_count = usize::from(ref_count);
                        let list_offset = id_size + 2;
                        let list_bytes = ref_count.checked_mul(id_size);
                        let end = list_bytes.and_then(|n| list_offset.checked_add(n));
                        if ref_count > 0 {
                            if let Some(raw_ids) = end.and_then(|e| ref_payload.get(list_offset..e))
                            {
                                on_dimg(DimgRefSlice {
                                    from_id,
                                    id_size: id_size as u8,
                                    raw_ids,
                                });
                            }
                        }
                    }
                }
                ref_cursor = next_refs;
            }
        }
        meta_cursor = rest;
    }
}

/// Counts `iinf`/`dimg` metadata records without allocating.
fn scan_meta_counts(bytes: &[u8]) -> MetaCounts {
    let mut counts = MetaCounts::default();
    visit_derived_meta_boxes(
        bytes,
        |_id, kind| {
            counts.infe_items += 1;
            if kind.is_some() {
                counts.derived_types += 1;
            }
        },
        |_dimg| {
            counts.dimg_boxes += 1;
        },
    );
    counts
}

fn spill_bytes<T>(count: usize, inline: usize) -> usize {
    if count > inline {
        count.saturating_mul(size_of::<T>())
    } else {
        0
    }
}

/// Exact upper bound on heap scratch memory allocated by derived-image peak estimation for `bytes`,
/// computed without allocating (`0` for non-derived containers and `<= 16` item / `<= 8` `dimg`
/// grids). Callers reserve this alongside `bytes.len()` before header inspection.
pub(in super::super) fn derived_scratch_bytes(bytes: &[u8]) -> usize {
    let counts = scan_meta_counts(bytes);
    if counts.dimg_boxes == 0 {
        return 0;
    }
    spill_bytes::<u32>(counts.infe_items, INLINE_META_ITEMS)
        .saturating_add(spill_bytes::<DerivedTypeEntry>(
            counts.derived_types,
            INLINE_DERIVED_ITEMS,
        ))
        .saturating_add(spill_bytes::<DimgRefSlice<'_>>(
            counts.dimg_boxes,
            INLINE_DERIVED_ITEMS,
        ))
        .saturating_add(spill_bytes::<Option<ChildCacheState>>(
            counts.infe_items,
            INLINE_META_ITEMS,
        ))
}

/// Sorts and deduplicates sorted `u32` IDs in place without allocating.
fn sort_and_dedup_ids(ids: &mut ScratchList<u32, INLINE_META_ITEMS>) {
    let slice = ids.as_mut_slice();
    slice.sort_unstable();
    let mut unique = 0usize;
    for read in 0..slice.len() {
        if unique == 0 || slice[read] != slice[unique - 1] {
            slice[unique] = slice[read];
            unique += 1;
        }
    }
    ids.truncate(unique);
}

/// Borrowed derived-image metadata (`iinf` items/types and `dimg` byte slices from `iref`).
struct DerivedItemMeta<'a> {
    known_ids: ScratchList<u32, INLINE_META_ITEMS>,
    derived_types: ScratchList<DerivedTypeEntry, INLINE_DERIVED_ITEMS>,
    dimg_refs: ScratchList<DimgRefSlice<'a>, INLINE_DERIVED_ITEMS>,
}

impl<'a> DerivedItemMeta<'a> {
    fn known_index(&self, item_id: u32) -> Option<usize> {
        self.known_ids.as_slice().binary_search(&item_id).ok()
    }

    fn derived_kind(&self, item_id: u32) -> Option<DerivedKind> {
        let slice = self.derived_types.as_slice();
        let idx = slice.binary_search_by_key(&item_id, |e| e.item_id).ok()?;
        Some(slice[idx].kind)
    }

    fn has_dimg(&self, from_id: u32) -> bool {
        let slice = self.dimg_refs.as_slice();
        let idx = slice.partition_point(|e| e.from_id < from_id);
        slice.get(idx).is_some_and(|e| e.from_id == from_id)
    }

    fn dimg_slices_for(&self, from_id: u32) -> &[DimgRefSlice<'a>] {
        let slice = self.dimg_refs.as_slice();
        let start = slice.partition_point(|e| e.from_id < from_id);
        let rest = &slice[start..];
        let count = rest.iter().take_while(|e| e.from_id == from_id).count();
        &rest[..count]
    }
}

/// Scans top-level ISOBMFF `meta` -> (`iinf`, `iref`) for derived image item graphs.
fn parse_derived_item_meta(bytes: &[u8]) -> Option<DerivedItemMeta<'_>> {
    let counts = scan_meta_counts(bytes);
    if counts.dimg_boxes == 0 {
        return None;
    }

    let mut known_ids = ScratchList::with_exact_capacity(counts.infe_items, 0u32);
    let mut derived_types = ScratchList::with_exact_capacity(
        counts.derived_types,
        DerivedTypeEntry {
            item_id: 0,
            kind: DerivedKind::Grid,
        },
    );
    let mut dimg_refs = ScratchList::with_exact_capacity(
        counts.dimg_boxes,
        DimgRefSlice {
            from_id: 0,
            id_size: 2,
            raw_ids: &[],
        },
    );

    visit_derived_meta_boxes(
        bytes,
        |item_id, kind| {
            known_ids.push(item_id);
            if let Some(kind) = kind {
                derived_types.push(DerivedTypeEntry { item_id, kind });
            }
        },
        |dimg| dimg_refs.push(dimg),
    );

    if dimg_refs.as_slice().is_empty() {
        return None;
    }
    sort_and_dedup_ids(&mut known_ids);
    derived_types
        .as_mut_slice()
        .sort_unstable_by_key(|e| e.item_id);
    dimg_refs.as_mut_slice().sort_unstable_by_key(|e| e.from_id);

    Some(DerivedItemMeta {
        known_ids,
        derived_types,
        dimg_refs,
    })
}

#[derive(Clone, Copy)]
struct TileFormatSummary {
    color_space: ColorSpace,
    luma_bpp: u8,
    chroma_bpp: u8,
    has_alpha: bool,
    alpha_bpp: u8,
    embedded_alpha: bool,
}

impl TileFormatSummary {
    fn grid_canvas_bytes(self, width: u32, height: u32) -> usize {
        let canvas_layout = HeifItemLayout {
            coded_dims: (width, height),
            out_dims: (width, height),
            color_space: self.color_space,
            luma_bpp: usize::from(self.luma_bpp),
            chroma_bpp: usize::from(self.chroma_bpp),
        };
        let mut bytes = item_transform_peak(canvas_layout, self.embedded_alpha).coded_bytes;
        if self.has_alpha && !self.embedded_alpha {
            bytes = bytes.saturating_add(libheif_plane_alloc_bytes(
                width,
                height,
                usize::from(self.alpha_bpp.max(1)),
            ));
        }
        bytes
    }
}

#[derive(Clone, Copy)]
struct ChildDecodeSummary {
    decode_peak: usize,
    format: TileFormatSummary,
}

#[derive(Clone, Copy)]
enum ChildCacheState {
    Invalid,
    Valid(ChildDecodeSummary),
}

struct VisitingStack {
    ids: [u32; MAX_DERIVED_DEPTH * 2 + 2],
    len: usize,
}

impl VisitingStack {
    fn from_seeds(seeds: [Option<u32>; 2]) -> Self {
        let mut stack = Self {
            ids: [0; MAX_DERIVED_DEPTH * 2 + 2],
            len: 0,
        };
        for id in seeds.into_iter().flatten() {
            let _ = stack.insert(id);
        }
        stack
    }

    fn insert(&mut self, id: u32) -> bool {
        if self.ids[..self.len].contains(&id) || self.len >= self.ids.len() {
            return false;
        }
        self.ids[self.len] = id;
        self.len += 1;
        true
    }

    fn remove(&mut self, id: u32) {
        if let Some(pos) = self.ids[..self.len].iter().position(|&v| v == id) {
            self.len -= 1;
            self.ids[pos] = self.ids[self.len];
        }
    }
}

fn record_top_peak(top: &mut [usize; MAX_GRID_DECODING_THREADS], peak: usize) {
    if peak <= top[MAX_GRID_DECODING_THREADS - 1] {
        return;
    }
    top[MAX_GRID_DECODING_THREADS - 1] = peak;
    top.sort_unstable_by(|a, b| b.cmp(a));
}

struct DerivedResolver<'a> {
    context: &'a HeifContext<'a>,
    meta: &'a DerivedItemMeta<'a>,
    visiting: VisitingStack,
    distinct_pixels: u64,
    cache: ScratchList<Option<ChildCacheState>, INLINE_META_ITEMS>,
}

impl<'a> DerivedResolver<'a> {
    fn new(
        context: &'a HeifContext<'a>,
        meta: &'a DerivedItemMeta<'a>,
        seeds: [Option<u32>; 2],
    ) -> Self {
        Self {
            context,
            meta,
            visiting: VisitingStack::from_seeds(seeds),
            distinct_pixels: 0,
            cache: ScratchList::filled(meta.known_ids.as_slice().len(), None),
        }
    }

    fn summarize_child(
        &mut self,
        child_id: u32,
        fallback_cs: ColorSpace,
        depth: usize,
    ) -> Option<ChildDecodeSummary> {
        let cache_idx = self.meta.known_index(child_id)?;
        if let Some(cached) = self.cache.as_slice()[cache_idx] {
            return match cached {
                ChildCacheState::Invalid => None,
                ChildCacheState::Valid(summary) => Some(summary),
            };
        }
        if depth >= MAX_DERIVED_DEPTH || !self.visiting.insert(child_id) {
            return None;
        }
        let Ok(handle) = self.context.image_handle(child_id) else {
            self.visiting.remove(child_id);
            self.cache.as_mut_slice()[cache_idx] = Some(ChildCacheState::Invalid);
            return None;
        };
        let cs = handle
            .preferred_decoding_colorspace()
            .unwrap_or(fallback_cs);
        let layout = item_layout_from_handle(&handle, cs);
        let has_alpha = handle.has_alpha_channel();
        let alpha_handle = find_alpha_handle(&handle);
        let alpha = alpha_handle.as_ref().map(|ah| {
            let alpha_cs = ah
                .preferred_decoding_colorspace()
                .unwrap_or(ColorSpace::Undefined);
            item_layout_from_handle(ah, alpha_cs)
        });
        let embedded_alpha = has_alpha && alpha.is_none();
        let primary_peak = item_transform_peak(layout, embedded_alpha);
        let child_pixels =
            layout_coded_pixels(layout).saturating_add(alpha.map_or(0, layout_coded_pixels));
        self.distinct_pixels = self.distinct_pixels.saturating_add(child_pixels);

        let sub_peak = self.estimate_item(child_id, layout, cs, depth + 1);
        let alpha_sub_peak = alpha_handle
            .zip(alpha)
            .and_then(|(ah, ah_layout)| {
                let ah_id = ah.item_id();
                self.visiting.insert(ah_id).then(|| {
                    let peak =
                        self.estimate_item(ah_id, ah_layout, ah_layout.color_space, depth + 1);
                    self.visiting.remove(ah_id);
                    peak
                })
            })
            .flatten();
        self.visiting.remove(child_id);

        let (alpha_peak, alpha_bpp) =
            alpha_phase_peak(layout, primary_peak, has_alpha, alpha, alpha_sub_peak);

        let decode_peak = primary_peak
            .peak_bytes
            .max(alpha_peak)
            .max(sub_peak.unwrap_or(0));
        let summary = ChildDecodeSummary {
            decode_peak,
            format: TileFormatSummary {
                color_space: cs,
                luma_bpp: layout.luma_bpp.min(usize::from(u8::MAX)) as u8,
                chroma_bpp: layout.chroma_bpp.min(usize::from(u8::MAX)) as u8,
                has_alpha,
                alpha_bpp: alpha_bpp.min(usize::from(u8::MAX)) as u8,
                embedded_alpha,
            },
        };
        self.cache.as_mut_slice()[cache_idx] = Some(ChildCacheState::Valid(summary));
        Some(summary)
    }

    fn estimate_item(
        &mut self,
        item_id: u32,
        parent_layout: HeifItemLayout,
        fallback_cs: ColorSpace,
        depth: usize,
    ) -> Option<usize> {
        let ref_slices = self.meta.dimg_slices_for(item_id);
        if ref_slices.is_empty() {
            return None;
        }
        let mut top_peaks = [0usize; MAX_GRID_DECODING_THREADS];
        let mut valid_count = 0usize;
        let mut first_format = None;

        for ref_slice in ref_slices {
            let id_size = usize::from(ref_slice.id_size);
            for chunk in ref_slice.raw_ids.chunks_exact(id_size) {
                if let Some(child_id) = read_item_id(chunk, 0, id_size) {
                    if let Some(summary) = self.summarize_child(child_id, fallback_cs, depth) {
                        valid_count += 1;
                        record_top_peak(&mut top_peaks, summary.decode_peak);
                        if first_format.is_none() {
                            first_format = Some(summary.format);
                        }
                    }
                }
            }
        }
        if valid_count == 0 {
            return None;
        }

        let (gw, gh) = parent_layout.coded_dims;
        let (canvas_bytes, concurrency) = match self.meta.derived_kind(item_id) {
            Some(DerivedKind::Iovl) => {
                let sample_bpp =
                    first_format.map_or(1, |f| usize::from(f.luma_bpp.max(f.chroma_bpp)));
                let canvas = rgb_or_interleaved_bytes(gw, gh, 3, sample_bpp);
                (canvas, 1usize)
            }
            Some(DerivedKind::Iden) => (0usize, 1usize),
            Some(DerivedKind::Grid) | None => {
                // `ImageItem_Grid::decode_full_grid_image` keeps the full grid canvas `inout_image`
                // allocated alongside up to `MAX_GRID_DECODING_THREADS` parallel tile decodes.
                let canvas = first_format.map_or(0, |f| f.grid_canvas_bytes(gw, gh));
                (canvas, valid_count.min(MAX_GRID_DECODING_THREADS))
            }
        };
        let concurrent_children = top_peaks[..concurrency]
            .iter()
            .copied()
            .fold(0usize, usize::saturating_add);
        Some(canvas_bytes.saturating_add(concurrent_children))
    }
}

/// Estimates peak live memory during `decode_into_pool` from an `ImageHandle` and container
/// bytes (accounting for derived `grid`/`iovl`/`iden` tile geometry when present).
pub(super) fn estimate_peak_decode_bytes(
    context: &HeifContext<'_>,
    image_handle: &ImageHandle,
    bytes: &[u8],
    color_space: ColorSpace,
    color_type: ColorType,
    coded_item_bytes: usize,
) -> HeifPeakEstimate {
    let has_alpha = image_handle.has_alpha_channel();
    let alpha_handle = find_alpha_handle(image_handle);
    let alpha = alpha_handle.as_ref().map(|handle| {
        let alpha_cs = handle
            .preferred_decoding_colorspace()
            .unwrap_or(ColorSpace::Undefined);
        item_layout_from_handle(handle, alpha_cs)
    });
    let primary = item_layout_from_handle(image_handle, color_space);
    let mut estimate = estimate_peak_decode_bytes_for_layout(HeifPeakLayout {
        primary,
        color_type,
        has_alpha,
        alpha,
        coded_item_bytes,
    });

    let primary_id = image_handle.item_id();
    let alpha_id = alpha_handle.as_ref().map(ImageHandle::item_id);
    if let Some(meta) = parse_derived_item_meta(bytes) {
        let has_primary_derived = meta.has_dimg(primary_id);
        let has_alpha_derived = alpha_id.is_some_and(|id| meta.has_dimg(id));
        if has_primary_derived || has_alpha_derived {
            let mut resolver = DerivedResolver::new(context, &meta, [Some(primary_id), alpha_id]);
            let primary_derived = resolver.estimate_item(primary_id, primary, color_space, 0);
            let alpha_derived = alpha_handle.zip(alpha).and_then(|(ah, ah_layout)| {
                resolver.estimate_item(ah.item_id(), ah_layout, ah_layout.color_space, 0)
            });
            if primary_derived.is_some() || alpha_derived.is_some() {
                let embedded_alpha = has_alpha && alpha.is_none();
                let primary_peak = item_transform_peak(primary, embedded_alpha);
                let (alpha_peak, _) =
                    alpha_phase_peak(primary, primary_peak, has_alpha, alpha, alpha_derived);
                let primary_pixels = layout_coded_pixels(primary)
                    .saturating_add(alpha.map_or(0, layout_coded_pixels));
                let pixel_decode_bytes = estimate
                    .pixel_decode_bytes
                    .max(primary_derived.unwrap_or(0))
                    .max(alpha_peak);
                let total_distinct_pixels = primary_pixels.saturating_add(resolver.distinct_pixels);
                estimate.pixel_decode_bytes = pixel_decode_bytes;
                estimate.native_decode_bytes = pixel_decode_bytes.saturating_add(coded_item_bytes);
                estimate.max_image_size_pixels = u64::try_from(pixel_decode_bytes)
                    .unwrap_or(u64::MAX)
                    .max(total_distinct_pixels);
            }
        }
    }

    estimate
}
