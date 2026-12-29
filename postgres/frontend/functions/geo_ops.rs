//! Ports of `src/backend/utils/adt/geo_ops.c`: the functions of the
//! geometric types `point`, `line`, `lseg`, `box`, `path`, `polygon` and
//! `circle`.
//!
//! # The stored forms
//!
//! A value of each type is a blob of `float8` numbers of 8 bytes each, the
//! least significant byte first. The numbers are the fields of the C struct
//! of the type, in the order of the struct.
//!
//! | Type | Bytes | Reader, writer |
//! |------|-------|----------------|
//! | `point` | x, y | [get_point], [point_datum] |
//! | `lseg` | x and y of the first point, x and y of the second point | [get_lseg], [lseg_datum] |
//! | `box` | x and y of the high corner, x and y of the low corner | [get_box], [box_datum] |
//! | `line` | A, B, C of the equation Ax + By + C = 0 | [get_line], [line_datum] |
//! | `circle` | x and y of the center, the radius | [get_circle], [circle_datum] |
//! | `path` | the number of points, 1 for a closed path or 0 for an open path, and 0, then x and y of each point | [get_path], [path_datum] |
//! | `polygon` | the number of points, the bounding box in the form of a `box`, then x and y of each point | [get_polygon], [polygon_datum] |
//!
//! The numbers of a `path` and a `polygon` that are not `float8` are `int32`,
//! in little-endian order. The third one of a `path` is the field
//! `dummy` of the C struct. These are the bytes that PostgreSQL has after the
//! varlena header.
//!
//! A `polygon` keeps its bounding box, as in PostgreSQL. The functions that
//! compare the positions of two polygons read only the box, so their cost
//! does not depend on the count of points. The box is also not always the
//! box that the points give: `box_poly` makes it from the corners of its
//! argument, and that box can have a negative zero where the box of the
//! points has a positive zero. `poly_box` shows the difference.
//!
//! # Numbers
//!
//! Most comparisons accept a difference of `EPSILON`, as the `FP` macros
//! of `geo_decls.h` do. They are not transitive.
//!
//! The arithmetic is that of the C code, one operation at a time. The
//! reference build of PostgreSQL (gcc on aarch64) computes one expression
//! of this file with a fused multiplication and addition: see [pg_hypot].
//! `circle_poly` calls sin() and cos() of the C library. The last digit of
//! their results can differ between two C libraries, as it does between
//! two platforms of PostgreSQL.
//!
//! Each row of pg_proc whose C function is in `geo_ops.c` has a port here.

#[cfg(test)]
mod tests;

use turso_core::{LimboError, Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_BINARY_REPRESENTATION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_INVALID_TEXT_REPRESENTATION,
    ERRCODE_PROGRAM_LIMIT_EXCEEDED, ERRCODE_STATEMENT_TOO_COMPLEX,
};
use crate::functions::float::{
    float8_div, float8_eq, float8_gt, float8_lt, float8_mi, float8_mul, float8_pl,
    float8in_internal, float8out_internal, float_overflow_error, float_underflow_error,
};
use crate::functions::numutils::isspace;
use crate::functions::pqformat::Message;
use crate::functions::varlena::palloc;
use crate::functions::{ports, Port};

pub(super) const PORTS: &[Port] = ports![
    box_in,
    box_out,
    box_recv,
    box_send,
    box_same,
    box_overlap,
    box_left,
    box_overleft,
    box_right,
    box_overright,
    box_below,
    box_overbelow,
    box_above,
    box_overabove,
    box_contained,
    box_contain,
    box_below_eq,
    box_above_eq,
    box_lt,
    box_gt,
    box_eq,
    box_le,
    box_ge,
    box_area,
    box_width,
    box_height,
    box_distance,
    box_center,
    box_intersect,
    box_diagonal,
    line_in,
    line_out,
    line_recv,
    line_send,
    line_construct_pp,
    line_intersect,
    line_parallel,
    line_perp,
    line_vertical,
    line_horizontal,
    line_eq,
    line_distance,
    line_interpt,
    path_area,
    path_in,
    path_out,
    path_recv,
    path_send,
    path_n_lt,
    path_n_gt,
    path_n_eq,
    path_n_le,
    path_n_ge,
    path_isclosed,
    path_isopen,
    path_npoints,
    path_close,
    path_open,
    path_inter,
    path_distance,
    path_length,
    point_in,
    point_out,
    point_recv,
    point_send,
    point_left,
    point_right,
    point_above,
    point_below,
    point_vert,
    point_horiz,
    point_eq,
    point_ne,
    point_distance,
    point_slope,
    lseg_in,
    lseg_out,
    lseg_recv,
    lseg_send,
    lseg_construct,
    lseg_length,
    lseg_intersect,
    lseg_parallel,
    lseg_perp,
    lseg_vertical,
    lseg_horizontal,
    lseg_eq,
    lseg_ne,
    lseg_lt,
    lseg_le,
    lseg_gt,
    lseg_ge,
    lseg_distance,
    lseg_center,
    lseg_interpt,
    dist_pl,
    dist_lp,
    dist_ps,
    dist_sp,
    dist_ppath,
    dist_pathp,
    dist_pb,
    dist_bp,
    dist_sl,
    dist_ls,
    dist_sb,
    dist_bs,
    dist_cpoly,
    dist_polyc,
    dist_ppoly,
    dist_polyp,
    close_pl,
    close_ps,
    close_lseg,
    close_pb,
    close_ls,
    close_sb,
    on_pl,
    on_ps,
    on_pb,
    box_contain_pt,
    on_ppath,
    on_sl,
    on_sb,
    inter_sl,
    inter_sb,
    inter_lb,
    poly_in,
    poly_out,
    poly_recv,
    poly_send,
    poly_left,
    poly_overleft,
    poly_right,
    poly_overright,
    poly_below,
    poly_overbelow,
    poly_above,
    poly_overabove,
    poly_same,
    poly_overlap,
    poly_contain,
    poly_contained,
    poly_contain_pt,
    pt_contained_poly,
    poly_distance,
    construct_point,
    point_add,
    point_sub,
    point_mul,
    point_div,
    points_box,
    box_add,
    box_sub,
    box_mul,
    box_div,
    point_box,
    boxes_bound_box,
    path_add,
    path_add_pt,
    path_sub_pt,
    path_mul_pt,
    path_div_pt,
    path_poly,
    poly_npoints,
    poly_center,
    poly_box,
    box_poly,
    poly_path,
    circle_in,
    circle_out,
    circle_recv,
    circle_send,
    circle_same,
    circle_overlap,
    circle_overleft,
    circle_left,
    circle_right,
    circle_overright,
    circle_contained,
    circle_contain,
    circle_below,
    circle_above,
    circle_overbelow,
    circle_overabove,
    circle_eq,
    circle_ne,
    circle_lt,
    circle_gt,
    circle_le,
    circle_ge,
    circle_add_pt,
    circle_sub_pt,
    circle_mul_pt,
    circle_div_pt,
    circle_area,
    circle_diameter,
    circle_radius,
    circle_distance,
    circle_contain_pt,
    pt_contained_circle,
    dist_pc,
    dist_cpoint,
    circle_center,
    cr_circle,
    circle_box,
    box_circle,
    circle_poly,
    poly_circle,
];

/// A `point`: the C struct `Point`.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct Point {
    x: f64,
    y: f64,
}

/// A `lseg`: the C struct `LSEG`, a line segment between two points.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct Lseg {
    p: [Point; 2],
}

/// A `line`: the C struct `LINE`, the line Ax + By + C = 0.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct Line {
    a: f64,
    b: f64,
    c: f64,
}

/// A `box`: the C struct `BOX`. The input functions put the larger x and
/// the larger y in `high`.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct GeoBox {
    high: Point,
    low: Point,
}

/// A `circle`: the C struct `CIRCLE`.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct Circle {
    center: Point,
    radius: f64,
}

/// A `path`: the C struct `PATH`. It has one point or more.
#[derive(Debug, Clone, Copy)]
struct Path<'a> {
    closed: bool,
    p: Points<'a>,
}

/// A `polygon`: the C struct `POLYGON`. It has one point or more.
#[derive(Debug, Clone, Copy)]
struct Polygon<'a> {
    boundbox: GeoBox,
    p: Points<'a>,
}

/// The points of a stored `path` or `polygon`: the array `p` of the C
/// structs. It reads each point from the bytes of the blob.
#[derive(Debug, Clone, Copy)]
struct Points<'a> {
    bytes: &'a [u8],
}

/// The count of bytes of a stored `float8`.
const FLOAT8_LEN: usize = 8;
/// The count of bytes of a stored point.
const POINT_LEN: usize = 2 * FLOAT8_LEN;
/// The size of a stored `int32`.
const INT32_LEN: usize = 4;
/// The size of what is before the points of a stored `path`: the fields
/// `npts`, `closed` and `dummy` of the C struct `PATH`.
const PATH_HEADER_LEN: usize = 3 * INT32_LEN;
/// The size of what is before the points of a stored `polygon`: the fields
/// `npts` and `boundbox` of the C struct `POLYGON`.
const POLYGON_HEADER_LEN: usize = INT32_LEN + 4 * FLOAT8_LEN;

impl<'a> Points<'a> {
    /// The count of points: `npts` of the C structs.
    #[allow(clippy::len_without_is_empty, reason = "a value has a point")]
    fn len(&self) -> usize {
        self.bytes.len() / POINT_LEN
    }

    /// The point `p[i]`.
    fn get(&self, i: usize) -> Point {
        read_point(&self.bytes[i * POINT_LEN..(i + 1) * POINT_LEN])
    }

    /// The points in their order.
    fn iter(&self) -> impl Iterator<Item = Point> + 'a {
        self.bytes.chunks_exact(POINT_LEN).map(read_point)
    }

    fn new(bytes: &'a [u8], npts: i32, type_name: &str) -> Self {
        assert!(
            npts > 0 && bytes.len() == npts as usize * POINT_LEN,
            "{} bytes are not the {npts} points of a {type_name} datum",
            bytes.len()
        );
        Self { bytes }
    }

    /// The last point.
    fn last(&self) -> Point {
        self.get(self.len() - 1)
    }
}

/// `DatumGetPointP`.
fn get_point(value: &Value) -> Point {
    let [x, y] = get_floats(value, "point");
    Point { x, y }
}

/// `PointPGetDatum`.
fn point_datum(point: Point) -> Value {
    floats_datum(&[point.x, point.y])
}

/// `DatumGetLsegP`.
fn get_lseg(value: &Value) -> Lseg {
    let [x0, y0, x1, y1] = get_floats(value, "lseg");
    Lseg {
        p: [Point { x: x0, y: y0 }, Point { x: x1, y: y1 }],
    }
}

/// `LsegPGetDatum`.
fn lseg_datum(lseg: Lseg) -> Value {
    floats_datum(&[lseg.p[0].x, lseg.p[0].y, lseg.p[1].x, lseg.p[1].y])
}

/// `DatumGetLineP`.
fn get_line(value: &Value) -> Line {
    let [a, b, c] = get_floats(value, "line");
    Line { a, b, c }
}

/// `LinePGetDatum`.
fn line_datum(line: Line) -> Value {
    floats_datum(&[line.a, line.b, line.c])
}

/// `DatumGetBoxP`.
fn get_box(value: &Value) -> GeoBox {
    let [high_x, high_y, low_x, low_y] = get_floats(value, "box");
    GeoBox {
        high: Point {
            x: high_x,
            y: high_y,
        },
        low: Point { x: low_x, y: low_y },
    }
}

/// `BoxPGetDatum`.
fn box_datum(geo_box: GeoBox) -> Value {
    floats_datum(&box_floats(&geo_box))
}

/// `DatumGetCircleP`.
fn get_circle(value: &Value) -> Circle {
    let [x, y, radius] = get_floats(value, "circle");
    Circle {
        center: Point { x, y },
        radius,
    }
}

/// `CirclePGetDatum`.
fn circle_datum(circle: Circle) -> Value {
    floats_datum(&[circle.center.x, circle.center.y, circle.radius])
}

/// `DatumGetPathP`.
fn get_path(value: &Value) -> Path<'_> {
    let bytes = get_blob(value, "path");
    assert!(
        bytes.len() > PATH_HEADER_LEN,
        "{} bytes are not a path datum",
        bytes.len()
    );
    let (header, points) = bytes.split_at(PATH_HEADER_LEN);
    let closed = read_int32(header, INT32_LEN);
    assert!(
        closed == 0 || closed == 1,
        "{closed} is not the closed flag of a path datum"
    );
    Path {
        closed: closed == 1,
        p: Points::new(points, read_int32(header, 0), "path"),
    }
}

/// `PathPGetDatum`: a path of `points`, which has one point or more.
#[cfg(test)]
fn path_datum(closed: bool, points: &[Point]) -> Value {
    let mut bytes = new_path(closed, points.len());
    for point in points {
        push_point(&mut bytes, *point);
    }
    datum::bytea(bytes)
}

/// `DatumGetPolygonP`.
fn get_polygon(value: &Value) -> Polygon<'_> {
    let bytes = get_blob(value, "polygon");
    assert!(
        bytes.len() > POLYGON_HEADER_LEN,
        "{} bytes are not a polygon datum",
        bytes.len()
    );
    let (header, points) = bytes.split_at(POLYGON_HEADER_LEN);
    let boundbox = &header[INT32_LEN..];
    Polygon {
        boundbox: GeoBox {
            high: read_point(&boundbox[..POINT_LEN]),
            low: read_point(&boundbox[POINT_LEN..]),
        },
        p: Points::new(points, read_int32(header, 0), "polygon"),
    }
}

/// `PolygonPGetDatum`: a polygon of `points`, which has one point or more,
/// with the bounding box `boundbox`.
fn polygon_datum(boundbox: &GeoBox, points: &[Point]) -> Value {
    let mut bytes = new_polygon(points.len());
    for point in points {
        push_point(&mut bytes, *point);
    }
    set_boundbox(&mut bytes, boundbox);
    datum::bytea(bytes)
}

/// The bytes of a stored path before its first point, with room for `npts`
/// points.
fn new_path(closed: bool, npts: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(PATH_HEADER_LEN + npts * POINT_LEN);
    push_npts(&mut bytes, npts);
    bytes.resize(PATH_HEADER_LEN, 0);
    set_closed(&mut bytes, closed);
    bytes
}

/// Writes whether the stored path `bytes` is closed.
fn set_closed(bytes: &mut [u8], closed: bool) {
    bytes[INT32_LEN..2 * INT32_LEN].copy_from_slice(&i32::from(closed).to_le_bytes());
}

/// Adds the number of points, the first field of a stored path or polygon.
fn push_npts(bytes: &mut Vec<u8>, npts: usize) {
    let npts = i32::try_from(npts).expect("the count of points is an int32");
    bytes.extend_from_slice(&npts.to_le_bytes());
}

/// The `int32` at the byte `at` of a stored path or polygon.
fn read_int32(bytes: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(bytes[at..at + INT32_LEN].try_into().expect("4 bytes"))
}

/// The bytes of a stored polygon before its first point, with room for
/// `npts` points. [set_boundbox] writes the bounding box when the points
/// are there.
fn new_polygon(npts: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(POLYGON_HEADER_LEN + npts * POINT_LEN);
    push_npts(&mut bytes, npts);
    bytes.resize(POLYGON_HEADER_LEN, 0);
    bytes
}

/// Writes the bounding box of the stored polygon `bytes`.
fn set_boundbox(bytes: &mut [u8], boundbox: &GeoBox) {
    for (chunk, float) in bytes[INT32_LEN..POLYGON_HEADER_LEN]
        .chunks_exact_mut(FLOAT8_LEN)
        .zip(box_floats(boundbox))
    {
        chunk.copy_from_slice(&float.to_le_bytes());
    }
}

/// The stored polygon `bytes`, which has its points and not yet its
/// bounding box, as a value with the bounding box of the points.
fn polygon_with_bound_box(mut bytes: Vec<u8>) -> Value {
    let boundbox = make_bound_box(Points::new(
        &bytes[POLYGON_HEADER_LEN..],
        read_int32(&bytes, 0),
        "polygon",
    ));
    set_boundbox(&mut bytes, &boundbox);
    datum::bytea(bytes)
}

/// Adds a point to the bytes of a stored path or polygon.
fn push_point(bytes: &mut Vec<u8>, point: Point) {
    bytes.extend_from_slice(&point.x.to_le_bytes());
    bytes.extend_from_slice(&point.y.to_le_bytes());
}

fn read_point(bytes: &[u8]) -> Point {
    Point {
        x: read_float(&bytes[..FLOAT8_LEN]),
        y: read_float(&bytes[FLOAT8_LEN..]),
    }
}

fn read_float(bytes: &[u8]) -> f64 {
    f64::from_le_bytes(bytes.try_into().expect("the 8 bytes of a float8"))
}

/// The numbers of a stored box, in their order.
fn box_floats(geo_box: &GeoBox) -> [f64; 4] {
    [geo_box.high.x, geo_box.high.y, geo_box.low.x, geo_box.low.y]
}

/// The numbers of a stored value of the type `type_name`, which has `N`
/// numbers.
fn get_floats<const N: usize>(value: &Value, type_name: &str) -> [f64; N] {
    let bytes = get_blob(value, type_name);
    assert!(
        bytes.len() == N * FLOAT8_LEN,
        "{} bytes are not a {type_name} datum",
        bytes.len()
    );
    let mut floats = [0.0; N];
    for (float, chunk) in floats.iter_mut().zip(bytes.chunks_exact(FLOAT8_LEN)) {
        *float = read_float(chunk);
    }
    floats
}

fn floats_datum(floats: &[f64]) -> Value {
    let mut bytes = Vec::with_capacity(floats.len() * FLOAT8_LEN);
    for float in floats {
        bytes.extend_from_slice(&float.to_le_bytes());
    }
    datum::bytea(bytes)
}

fn get_blob<'a>(value: &'a Value, type_name: &str) -> &'a [u8] {
    match value {
        Value::Blob(blob) => blob,
        other => panic!("{other:?} is not a {type_name} datum"),
    }
}

/// `EPSILON` of `geo_decls.h`: two numbers that differ by this much or less
/// are equal for most of the comparisons of this file.
const EPSILON: f64 = 1.0E-06;

/// `FPzero`.
fn fp_zero(a: f64) -> bool {
    a.abs() <= EPSILON
}

/// `FPeq`. It is false when an argument is a NaN, as are the next five.
fn fp_eq(a: f64, b: f64) -> bool {
    a == b || (a - b).abs() <= EPSILON
}

/// `FPne`.
fn fp_ne(a: f64, b: f64) -> bool {
    a != b && (a - b).abs() > EPSILON
}

/// `FPlt`.
fn fp_lt(a: f64, b: f64) -> bool {
    a + EPSILON < b
}

/// `FPle`.
fn fp_le(a: f64, b: f64) -> bool {
    a <= b + EPSILON
}

/// `FPgt`.
fn fp_gt(a: f64, b: f64) -> bool {
    a > b + EPSILON
}

/// `FPge`.
fn fp_ge(a: f64, b: f64) -> bool {
    a + EPSILON >= b
}

/// Ports that take two values and give a `bool`. Each argument has a name
/// and the function that reads its stored form.
macro_rules! predicates {
    ($($name:ident($a:ident: $get_a:ident, $b:ident: $get_b:ident) = $result:expr;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let $a = $get_a(call.datum(0));
            let $b = $get_b(call.datum(1));
            Ok(datum::bool($result))
        }
    )*};
}

/// Ports that take two values and give a `float8`.
macro_rules! distances {
    ($($name:ident($a:ident: $get_a:ident, $b:ident: $get_b:ident) = $result:expr;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let $a = $get_a(call.datum(0));
            let $b = $get_b(call.datum(1));
            Ok(datum::float8($result))
        }
    )*};
}

/// Ports that take two values and give a `point`, or NULL when the
/// distance that the C function computes with the point is a NaN.
macro_rules! closest_points {
    ($($name:ident($a:ident: $get_a:ident, $b:ident: $get_b:ident, $point:ident) = $distance:expr;)*) => {$(
        fn $name(call: &Call<'_>) -> Result<Value> {
            let $a = $get_a(call.datum(0));
            let $b = $get_b(call.datum(1));
            let mut $point = Point::default();
            if f64::is_nan($distance) {
                return Ok(Value::Null);
            }
            Ok(point_datum($point))
        }
    )*};
}

/// Reads a box from `(x1,y1),(x2,y2)` or from the older `(x1,y1,x2,y2)`.
fn box_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let mut corners = [Point::default(); 2];
    let mut next = corners.iter_mut();
    path_decode(
        str,
        false,
        2,
        &mut |point| *next.next().expect("two points") = point,
        None,
        "box",
        str,
    )?;
    let mut geo_box = GeoBox {
        high: corners[0],
        low: corners[1],
    };
    reorder_corners(&mut geo_box);
    Ok(box_datum(geo_box))
}

fn box_out(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    Ok(datum::cstring(path_encode(
        PathDelim::None,
        [geo_box.high, geo_box.low].into_iter(),
        extra_float_digits(call),
    )))
}

fn box_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let mut geo_box = GeoBox {
        high: Point {
            x: pq_getmsgfloat8(&mut buf)?,
            y: pq_getmsgfloat8(&mut buf)?,
        },
        low: Point {
            x: pq_getmsgfloat8(&mut buf)?,
            y: pq_getmsgfloat8(&mut buf)?,
        },
    };
    reorder_corners(&mut geo_box);
    Ok(box_datum(geo_box))
}

fn box_send(call: &Call<'_>) -> Result<Value> {
    Ok(send_floats(&box_floats(&get_box(call.datum(0)))))
}

predicates! {
    box_same(box1: get_box, box2: get_box) =
        point_eq_point(&box1.high, &box2.high) && point_eq_point(&box1.low, &box2.low);
    box_overlap(box1: get_box, box2: get_box) = box_ov(&box1, &box2);
    // Is box1 strictly left of box2?
    box_left(box1: get_box, box2: get_box) = fp_lt(box1.high.x, box2.low.x);
    // Is the right edge of box1 at or left of the right edge of box2?
    box_overleft(box1: get_box, box2: get_box) = fp_le(box1.high.x, box2.high.x);
    box_right(box1: get_box, box2: get_box) = fp_gt(box1.low.x, box2.high.x);
    // Is the left edge of box1 at or right of the left edge of box2?
    box_overright(box1: get_box, box2: get_box) = fp_ge(box1.low.x, box2.low.x);
    box_below(box1: get_box, box2: get_box) = fp_lt(box1.high.y, box2.low.y);
    // Is the upper edge of box1 at or below the upper edge of box2?
    box_overbelow(box1: get_box, box2: get_box) = fp_le(box1.high.y, box2.high.y);
    box_above(box1: get_box, box2: get_box) = fp_gt(box1.low.y, box2.high.y);
    // Is the lower edge of box1 at or above the lower edge of box2?
    box_overabove(box1: get_box, box2: get_box) = fp_ge(box1.low.y, box2.low.y);
    box_contained(box1: get_box, box2: get_box) = box_contain_box(&box2, &box1);
    box_contain(box1: get_box, box2: get_box) = box_contain_box(&box1, &box2);
    // The next two are obsolete. They accept boxes whose edges touch,
    // which box_below and box_above refuse.
    box_below_eq(box1: get_box, box2: get_box) = fp_le(box1.high.y, box2.low.y);
    box_above_eq(box1: get_box, box2: get_box) = fp_ge(box1.low.y, box2.high.y);
    // The next five compare the areas of the boxes.
    box_lt(box1: get_box, box2: get_box) = fp_lt(box_ar(&box1)?, box_ar(&box2)?);
    box_gt(box1: get_box, box2: get_box) = fp_gt(box_ar(&box1)?, box_ar(&box2)?);
    box_eq(box1: get_box, box2: get_box) = fp_eq(box_ar(&box1)?, box_ar(&box2)?);
    box_le(box1: get_box, box2: get_box) = fp_le(box_ar(&box1)?, box_ar(&box2)?);
    box_ge(box1: get_box, box2: get_box) = fp_ge(box_ar(&box1)?, box_ar(&box2)?);
}

fn box_area(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(box_ar(&get_box(call.datum(0)))?))
}

fn box_width(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(box_wd(&get_box(call.datum(0)))?))
}

fn box_height(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(box_ht(&get_box(call.datum(0)))?))
}

distances! {
    // The distance between the centers of the boxes.
    box_distance(box1: get_box, box2: get_box) = {
        let a = box_cn(&box1)?;
        let b = box_cn(&box2)?;
        point_dt(&a, &b)?
    };
}

fn box_center(call: &Call<'_>) -> Result<Value> {
    Ok(point_datum(box_cn(&get_box(call.datum(0)))?))
}

/// The part that two boxes share, or NULL when they do not overlap.
fn box_intersect(call: &Call<'_>) -> Result<Value> {
    let box1 = get_box(call.datum(0));
    let box2 = get_box(call.datum(1));
    if !box_ov(&box1, &box2) {
        return Ok(Value::Null);
    }
    Ok(box_datum(GeoBox {
        high: Point {
            x: float8_min(box1.high.x, box2.high.x),
            y: float8_min(box1.high.y, box2.high.y),
        },
        low: Point {
            x: float8_max(box1.low.x, box2.low.x),
            y: float8_max(box1.low.y, box2.low.y),
        },
    }))
}

/// The diagonal of a box from its high corner to its low corner.
fn box_diagonal(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    Ok(lseg_datum(statlseg_construct(&geo_box.high, &geo_box.low)))
}

/// Reads a line from `{A,B,C}` or from two points of it in a form of
/// `lseg`.
fn line_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let s = skip_spaces(str);
    let line = if peek(s) == LDELIM_L {
        let line = line_decode(&s[1..], str)?;
        if fp_zero(line.a) && fp_zero(line.b) {
            return Err(ereport(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                "invalid line specification: A and B cannot both be zero",
            ));
        }
        line
    } else {
        let mut lseg = Lseg::default();
        let mut next = lseg.p.iter_mut();
        path_decode(
            s,
            true,
            2,
            &mut |point| *next.next().expect("two points") = point,
            None,
            "line",
            str,
        )?;
        if point_eq_point(&lseg.p[0], &lseg.p[1]) {
            return Err(ereport(
                ERRCODE_INVALID_TEXT_REPRESENTATION,
                "invalid line specification: must be two distinct points",
            ));
        }
        line_construct(&lseg.p[0], lseg_sl(&lseg)?)?
    };
    Ok(line_datum(line))
}

fn line_out(call: &Call<'_>) -> Result<Value> {
    let line = get_line(call.datum(0));
    let extra_float_digits = extra_float_digits(call);
    let astr = float8out_internal(line.a, extra_float_digits);
    let bstr = float8out_internal(line.b, extra_float_digits);
    let cstr = float8out_internal(line.c, extra_float_digits);
    Ok(datum::cstring(format!("{{{astr},{bstr},{cstr}}}")))
}

fn line_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let line = Line {
        a: pq_getmsgfloat8(&mut buf)?,
        b: pq_getmsgfloat8(&mut buf)?,
        c: pq_getmsgfloat8(&mut buf)?,
    };
    if fp_zero(line.a) && fp_zero(line.b) {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            "invalid line specification: A and B cannot both be zero",
        ));
    }
    Ok(line_datum(line))
}

fn line_send(call: &Call<'_>) -> Result<Value> {
    let line = get_line(call.datum(0));
    Ok(send_floats(&[line.a, line.b, line.c]))
}

/// The line through two points.
fn line_construct_pp(call: &Call<'_>) -> Result<Value> {
    let pt1 = get_point(call.datum(0));
    let pt2 = get_point(call.datum(1));
    if point_eq_point(&pt1, &pt2) {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid line specification: must be two distinct points",
        ));
    }
    Ok(line_datum(line_construct(&pt1, point_sl(&pt1, &pt2)?)?))
}

predicates! {
    line_intersect(l1: get_line, l2: get_line) = line_interpt_line(None, &l1, &l2)?;
    line_parallel(l1: get_line, l2: get_line) = !line_interpt_line(None, &l1, &l2)?;
    line_perp(l1: get_line, l2: get_line) = {
        if fp_zero(l1.a) {
            fp_zero(l2.b)
        } else if fp_zero(l2.a) {
            fp_zero(l1.b)
        } else if fp_zero(l1.b) {
            fp_zero(l2.a)
        } else if fp_zero(l2.b) {
            fp_zero(l1.a)
        } else {
            fp_eq(
                float8_div(float8_mul(l1.a, l2.a)?, float8_mul(l1.b, l2.b)?)?,
                -1.0,
            )
        }
    };
    // Lines whose parameters are in proportion are the same line.
    line_eq(l1: get_line, l2: get_line) = {
        if l1.a.is_nan()
            || l1.b.is_nan()
            || l1.c.is_nan()
            || l2.a.is_nan()
            || l2.b.is_nan()
            || l2.c.is_nan()
        {
            // With a NaN, only lines with the same parameters are equal.
            float8_eq(l1.a, l2.a) && float8_eq(l1.b, l2.b) && float8_eq(l1.c, l2.c)
        } else {
            let ratio = if !fp_zero(l2.a) {
                float8_div(l1.a, l2.a)?
            } else if !fp_zero(l2.b) {
                float8_div(l1.b, l2.b)?
            } else if !fp_zero(l2.c) {
                float8_div(l1.c, l2.c)?
            } else {
                1.0
            };
            fp_eq(l1.a, float8_mul(ratio, l2.a)?)
                && fp_eq(l1.b, float8_mul(ratio, l2.b)?)
                && fp_eq(l1.c, float8_mul(ratio, l2.c)?)
        }
    };
}

fn line_vertical(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(fp_zero(get_line(call.datum(0)).b)))
}

fn line_horizontal(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(fp_zero(get_line(call.datum(0)).a)))
}

distances! {
    line_distance(l1: get_line, l2: get_line) = {
        if line_interpt_line(None, &l1, &l2)? {
            // The lines cross.
            0.0
        } else {
            let ratio = if !fp_zero(l1.a) && !l1.a.is_nan() && !fp_zero(l2.a) && !l2.a.is_nan() {
                float8_div(l1.a, l2.a)?
            } else if !fp_zero(l1.b) && !l1.b.is_nan() && !fp_zero(l2.b) && !l2.b.is_nan() {
                float8_div(l1.b, l2.b)?
            } else {
                1.0
            };
            float8_div(
                float8_mi(l1.c, float8_mul(ratio, l2.c)?)?.abs(),
                pg_hypot(l1.a, l1.b)?,
            )?
        }
    };
}

/// The point where two lines cross, or NULL when they are parallel.
fn line_interpt(call: &Call<'_>) -> Result<Value> {
    let l1 = get_line(call.datum(0));
    let l2 = get_line(call.datum(1));
    let mut result = Point::default();
    if !line_interpt_line(Some(&mut result), &l1, &l2)? {
        return Ok(Value::Null);
    }
    Ok(point_datum(result))
}

/// The area of a closed path, or NULL for an open path.
fn path_area(call: &Call<'_>) -> Result<Value> {
    let path = get_path(call.datum(0));
    if !path.closed {
        return Ok(Value::Null);
    }
    let npts = path.p.len();
    let mut area = 0.0;
    for i in 0..npts {
        let j = (i + 1) % npts;
        let (pi, pj) = (path.p.get(i), path.p.get(j));
        area = float8_pl(area, float8_mul(pi.x, pj.y)?)?;
        area = float8_mi(area, float8_mul(pi.y, pj.x)?)?;
    }
    Ok(datum::float8(float8_div(area.abs(), 2.0)?))
}

/// Reads a path from `((x,y),...)` for a closed path, `[(x,y),...]` for an
/// open path, or the points with no delimiter around them, which is a
/// closed path.
fn path_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let invalid_syntax = || invalid_input_syntax("path", str);

    let npts = pair_count(str, DELIM);
    if npts <= 0 {
        return Err(invalid_syntax());
    }

    let mut s = skip_spaces(str);
    let mut depth = 0;
    // Skip one left parenthesis that is the only one of the text.
    if peek(s) == LDELIM && s.rfind(char::from(LDELIM)) == Some(0) {
        s = &s[1..];
        depth += 1;
    }

    let npts = check_point_count(npts, PATH_OFFSET_OF_P)?;
    let mut bytes = new_path(false, npts);
    let isopen = path_decode(
        s,
        true,
        npts,
        &mut |point| push_point(&mut bytes, point),
        Some(&mut s),
        "path",
        str,
    )?;

    if depth >= 1 {
        if peek(s) != RDELIM {
            return Err(invalid_syntax());
        }
        s = skip_spaces(&s[1..]);
    }
    if !s.is_empty() {
        return Err(invalid_syntax());
    }

    set_closed(&mut bytes, !isopen);
    Ok(datum::bytea(bytes))
}

fn path_out(call: &Call<'_>) -> Result<Value> {
    let path = get_path(call.datum(0));
    let path_delim = if path.closed {
        PathDelim::Closed
    } else {
        PathDelim::Open
    };
    Ok(datum::cstring(path_encode(
        path_delim,
        path.p.iter(),
        extra_float_digits(call),
    )))
}

/// The binary form is the closed flag (one byte), the count of points
/// (int32) and the points.
fn path_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let closed = buf.pq_getmsgbyte()?;
    let npts = recv_point_count(&mut buf, PATH_OFFSET_OF_P, "path")?;
    let mut bytes = new_path(closed != 0, npts.min(buf.remaining() / POINT_LEN));
    recv_points(&mut buf, npts, &mut bytes)?;
    Ok(datum::bytea(bytes))
}

fn path_send(call: &Call<'_>) -> Result<Value> {
    let path = get_path(call.datum(0));
    let mut buf = Vec::with_capacity(5 + path.p.len() * POINT_LEN);
    buf.push(u8::from(path.closed));
    send_points(&mut buf, path.p);
    Ok(datum::bytea(buf))
}

predicates! {
    // The next five compare the counts of points of the paths.
    path_n_lt(p1: get_path, p2: get_path) = p1.p.len() < p2.p.len();
    path_n_gt(p1: get_path, p2: get_path) = p1.p.len() > p2.p.len();
    path_n_eq(p1: get_path, p2: get_path) = p1.p.len() == p2.p.len();
    path_n_le(p1: get_path, p2: get_path) = p1.p.len() <= p2.p.len();
    path_n_ge(p1: get_path, p2: get_path) = p1.p.len() >= p2.p.len();
}

fn path_isclosed(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(get_path(call.datum(0)).closed))
}

fn path_isopen(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!get_path(call.datum(0)).closed))
}

fn path_npoints(call: &Call<'_>) -> Result<Value> {
    Ok(npoints_datum(get_path(call.datum(0)).p))
}

fn path_close(call: &Call<'_>) -> Result<Value> {
    Ok(with_closed(call.datum(0), true))
}

fn path_open(call: &Call<'_>) -> Result<Value> {
    Ok(with_closed(call.datum(0), false))
}

predicates! {
    // Does a segment of p1 cross a segment of p2?
    path_inter(p1: get_path, p2: get_path) = {
        // A quick test with the boxes of the paths. C computes them here
        // with float8_min and float8_max, which give the same boxes.
        let b1 = make_bound_box(p1.p);
        let b2 = make_bound_box(p2.p);
        box_ov(&b1, &b2) && {
            let mut crossing = false;
            'segments: for seg1 in path_segments(&p1) {
                for seg2 in path_segments(&p2) {
                    if lseg_interpt_lseg(None, &seg1, &seg2)? {
                        crossing = true;
                        break 'segments;
                    }
                }
            }
            crossing
        }
    };
}

/// The least distance between a segment of one path and a segment of the
/// other, or NULL when a path has no segment.
fn path_distance(call: &Call<'_>) -> Result<Value> {
    let p1 = get_path(call.datum(0));
    let p2 = get_path(call.datum(1));
    let mut min = None;
    for seg1 in path_segments(&p1) {
        for seg2 in path_segments(&p2) {
            let tmp = lseg_closept_lseg(None, &seg1, &seg2)?;
            if min.is_none_or(|min| float8_lt(tmp, min)) {
                min = Some(tmp);
            }
        }
    }
    Ok(min.map_or(Value::Null, datum::float8))
}

fn path_length(call: &Call<'_>) -> Result<Value> {
    let path = get_path(call.datum(0));
    let mut result = 0.0;
    for seg in path_segments(&path) {
        result = float8_pl(result, point_dt(&seg.p[0], &seg.p[1])?)?;
    }
    Ok(datum::float8(result))
}

/// Reads a point from `(x,y)` or `x,y`.
fn point_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    Ok(point_datum(pair_decode(str, None, "point", str)?))
}

fn point_out(call: &Call<'_>) -> Result<Value> {
    let pt = get_point(call.datum(0));
    Ok(datum::cstring(path_encode(
        PathDelim::None,
        std::iter::once(pt),
        extra_float_digits(call),
    )))
}

fn point_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    Ok(point_datum(Point {
        x: pq_getmsgfloat8(&mut buf)?,
        y: pq_getmsgfloat8(&mut buf)?,
    }))
}

fn point_send(call: &Call<'_>) -> Result<Value> {
    let pt = get_point(call.datum(0));
    Ok(send_floats(&[pt.x, pt.y]))
}

predicates! {
    point_left(pt1: get_point, pt2: get_point) = fp_lt(pt1.x, pt2.x);
    point_right(pt1: get_point, pt2: get_point) = fp_gt(pt1.x, pt2.x);
    point_above(pt1: get_point, pt2: get_point) = fp_gt(pt1.y, pt2.y);
    point_below(pt1: get_point, pt2: get_point) = fp_lt(pt1.y, pt2.y);
    point_vert(pt1: get_point, pt2: get_point) = fp_eq(pt1.x, pt2.x);
    point_horiz(pt1: get_point, pt2: get_point) = fp_eq(pt1.y, pt2.y);
    point_eq(pt1: get_point, pt2: get_point) = point_eq_point(&pt1, &pt2);
    point_ne(pt1: get_point, pt2: get_point) = !point_eq_point(&pt1, &pt2);
}

distances! {
    point_distance(pt1: get_point, pt2: get_point) = point_dt(&pt1, &pt2)?;
    point_slope(pt1: get_point, pt2: get_point) = point_sl(&pt1, &pt2)?;
}

/// Reads a line segment from `[(x1,y1),(x2,y2)]`, `((x1,y1),(x2,y2))`,
/// `(x1,y1),(x2,y2)`, `x1,y1,x2,y2` or the older `(x1,y1,x2,y2)`.
fn lseg_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let mut lseg = Lseg::default();
    let mut next = lseg.p.iter_mut();
    path_decode(
        str,
        true,
        2,
        &mut |point| *next.next().expect("two points") = point,
        None,
        "lseg",
        str,
    )?;
    Ok(lseg_datum(lseg))
}

fn lseg_out(call: &Call<'_>) -> Result<Value> {
    let ls = get_lseg(call.datum(0));
    Ok(datum::cstring(path_encode(
        PathDelim::Open,
        ls.p.into_iter(),
        extra_float_digits(call),
    )))
}

fn lseg_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let mut lseg = Lseg::default();
    for point in &mut lseg.p {
        point.x = pq_getmsgfloat8(&mut buf)?;
        point.y = pq_getmsgfloat8(&mut buf)?;
    }
    Ok(lseg_datum(lseg))
}

fn lseg_send(call: &Call<'_>) -> Result<Value> {
    let ls = get_lseg(call.datum(0));
    Ok(send_floats(&[ls.p[0].x, ls.p[0].y, ls.p[1].x, ls.p[1].y]))
}

fn lseg_construct(call: &Call<'_>) -> Result<Value> {
    let pt1 = get_point(call.datum(0));
    let pt2 = get_point(call.datum(1));
    Ok(lseg_datum(statlseg_construct(&pt1, &pt2)))
}

fn lseg_length(call: &Call<'_>) -> Result<Value> {
    let lseg = get_lseg(call.datum(0));
    Ok(datum::float8(point_dt(&lseg.p[0], &lseg.p[1])?))
}

predicates! {
    lseg_intersect(l1: get_lseg, l2: get_lseg) = lseg_interpt_lseg(None, &l1, &l2)?;
    lseg_parallel(l1: get_lseg, l2: get_lseg) = fp_eq(lseg_sl(&l1)?, lseg_sl(&l2)?);
    lseg_perp(l1: get_lseg, l2: get_lseg) = fp_eq(lseg_sl(&l1)?, lseg_invsl(&l2)?);
    lseg_eq(l1: get_lseg, l2: get_lseg) =
        point_eq_point(&l1.p[0], &l2.p[0]) && point_eq_point(&l1.p[1], &l2.p[1]);
    lseg_ne(l1: get_lseg, l2: get_lseg) =
        !point_eq_point(&l1.p[0], &l2.p[0]) || !point_eq_point(&l1.p[1], &l2.p[1]);
    // The next four compare the lengths of the segments.
    lseg_lt(l1: get_lseg, l2: get_lseg) =
        fp_lt(point_dt(&l1.p[0], &l1.p[1])?, point_dt(&l2.p[0], &l2.p[1])?);
    lseg_le(l1: get_lseg, l2: get_lseg) =
        fp_le(point_dt(&l1.p[0], &l1.p[1])?, point_dt(&l2.p[0], &l2.p[1])?);
    lseg_gt(l1: get_lseg, l2: get_lseg) =
        fp_gt(point_dt(&l1.p[0], &l1.p[1])?, point_dt(&l2.p[0], &l2.p[1])?);
    lseg_ge(l1: get_lseg, l2: get_lseg) =
        fp_ge(point_dt(&l1.p[0], &l1.p[1])?, point_dt(&l2.p[0], &l2.p[1])?);
}

fn lseg_vertical(call: &Call<'_>) -> Result<Value> {
    let lseg = get_lseg(call.datum(0));
    Ok(datum::bool(fp_eq(lseg.p[0].x, lseg.p[1].x)))
}

fn lseg_horizontal(call: &Call<'_>) -> Result<Value> {
    let lseg = get_lseg(call.datum(0));
    Ok(datum::bool(fp_eq(lseg.p[0].y, lseg.p[1].y)))
}

distances! {
    lseg_distance(l1: get_lseg, l2: get_lseg) = lseg_closept_lseg(None, &l1, &l2)?;
}

fn lseg_center(call: &Call<'_>) -> Result<Value> {
    let lseg = get_lseg(call.datum(0));
    Ok(point_datum(Point {
        x: float8_div(float8_pl(lseg.p[0].x, lseg.p[1].x)?, 2.0)?,
        y: float8_div(float8_pl(lseg.p[0].y, lseg.p[1].y)?, 2.0)?,
    }))
}

/// The point where two segments cross, or NULL when they do not.
fn lseg_interpt(call: &Call<'_>) -> Result<Value> {
    let l1 = get_lseg(call.datum(0));
    let l2 = get_lseg(call.datum(1));
    let mut result = Point::default();
    if !lseg_interpt_lseg(Some(&mut result), &l1, &l2)? {
        return Ok(Value::Null);
    }
    Ok(point_datum(result))
}

distances! {
    dist_pl(pt: get_point, line: get_line) = line_closept_point(None, &line, &pt)?;
    dist_lp(line: get_line, pt: get_point) = line_closept_point(None, &line, &pt)?;
    dist_ps(pt: get_point, lseg: get_lseg) = lseg_closept_point(None, &lseg, &pt)?;
    dist_sp(lseg: get_lseg, pt: get_point) = lseg_closept_point(None, &lseg, &pt)?;
    dist_ppath(pt: get_point, path: get_path) = dist_ppath_internal(&pt, &path)?;
    dist_pathp(path: get_path, pt: get_point) = dist_ppath_internal(&pt, &path)?;
    dist_pb(pt: get_point, geo_box: get_box) = box_closept_point(None, &geo_box, &pt)?;
    dist_bp(geo_box: get_box, pt: get_point) = box_closept_point(None, &geo_box, &pt)?;
    dist_sl(lseg: get_lseg, line: get_line) = lseg_closept_line(None, &lseg, &line)?;
    dist_ls(line: get_line, lseg: get_lseg) = lseg_closept_line(None, &lseg, &line)?;
    dist_sb(lseg: get_lseg, geo_box: get_box) = box_closept_lseg(None, &geo_box, &lseg)?;
    dist_bs(geo_box: get_box, lseg: get_lseg) = box_closept_lseg(None, &geo_box, &lseg)?;
    dist_cpoly(circle: get_circle, poly: get_polygon) = dist_cpoly_internal(&circle, &poly)?;
    dist_polyc(poly: get_polygon, circle: get_circle) = dist_cpoly_internal(&circle, &poly)?;
    dist_ppoly(point: get_point, poly: get_polygon) = dist_ppoly_internal(&point, &poly)?;
    dist_polyp(poly: get_polygon, point: get_point) = dist_ppoly_internal(&point, &poly)?;
}

closest_points! {
    close_pl(pt: get_point, line: get_line, result) =
        line_closept_point(Some(&mut result), &line, &pt)?;
    close_ps(pt: get_point, lseg: get_lseg, result) =
        lseg_closept_point(Some(&mut result), &lseg, &pt)?;
    close_pb(pt: get_point, geo_box: get_box, result) =
        box_closept_point(Some(&mut result), &geo_box, &pt)?;
    close_sb(lseg: get_lseg, geo_box: get_box, result) =
        box_closept_lseg(Some(&mut result), &geo_box, &lseg)?;
}

/// The point of the second segment that is nearest to the first segment,
/// or NULL when the segments have the same slope.
fn close_lseg(call: &Call<'_>) -> Result<Value> {
    let l1 = get_lseg(call.datum(0));
    let l2 = get_lseg(call.datum(1));
    if lseg_sl(&l1)? == lseg_sl(&l2)? {
        return Ok(Value::Null);
    }
    let mut result = Point::default();
    if lseg_closept_lseg(Some(&mut result), &l2, &l1)?.is_nan() {
        return Ok(Value::Null);
    }
    Ok(point_datum(result))
}

/// The point of a segment that is nearest to a line, or NULL when they
/// have the same slope.
fn close_ls(call: &Call<'_>) -> Result<Value> {
    let line = get_line(call.datum(0));
    let lseg = get_lseg(call.datum(1));
    if lseg_sl(&lseg)? == line_sl(&line)? {
        return Ok(Value::Null);
    }
    let mut result = Point::default();
    if lseg_closept_line(Some(&mut result), &lseg, &line)?.is_nan() {
        return Ok(Value::Null);
    }
    Ok(point_datum(result))
}

predicates! {
    on_pl(pt: get_point, line: get_line) = line_contain_point(&line, &pt)?;
    on_ps(pt: get_point, lseg: get_lseg) = lseg_contain_point(&lseg, &pt)?;
    on_pb(pt: get_point, geo_box: get_box) = box_contain_point(&geo_box, &pt);
    box_contain_pt(geo_box: get_box, pt: get_point) = box_contain_point(&geo_box, &pt);
    // Is the point on a segment of an open path, or in or on a closed path?
    on_ppath(pt: get_point, path: get_path) = {
        if path.closed {
            point_inside(&pt, path.p)? != 0
        } else {
            let mut on_segment = false;
            let mut a = point_dt(&pt, &path.p.get(0))?;
            for i in 0..path.p.len() - 1 {
                let b = point_dt(&pt, &path.p.get(i + 1))?;
                if fp_eq(float8_pl(a, b)?, point_dt(&path.p.get(i), &path.p.get(i + 1))?) {
                    on_segment = true;
                    break;
                }
                a = b;
            }
            on_segment
        }
    };
    // Are the two ends of the segment on the line?
    on_sl(lseg: get_lseg, line: get_line) =
        line_contain_point(&line, &lseg.p[0])? && line_contain_point(&line, &lseg.p[1])?;
    on_sb(lseg: get_lseg, geo_box: get_box) = box_contain_lseg(&geo_box, &lseg);
    inter_sl(lseg: get_lseg, line: get_line) = lseg_interpt_line(None, &lseg, &line)?;
    inter_sb(lseg: get_lseg, geo_box: get_box) = box_interpt_lseg(None, &geo_box, &lseg)?;
    // Does the line cross a side of the box?
    inter_lb(line: get_line, geo_box: get_box) = {
        let low = geo_box.low;
        let high = geo_box.high;
        let corners = [
            low,
            Point { x: low.x, y: high.y },
            high,
            Point { x: high.x, y: low.y },
        ];
        // The C code keeps two points and changes one of them for each
        // side, so the ends of the sides are in this order.
        let sides = [
            statlseg_construct(&corners[0], &corners[1]),
            statlseg_construct(&corners[2], &corners[1]),
            statlseg_construct(&corners[2], &corners[3]),
            statlseg_construct(&corners[0], &corners[3]),
        ];
        let mut crossing = false;
        for bseg in &sides {
            if lseg_interpt_line(None, bseg, &line)? {
                crossing = true;
                break;
            }
        }
        crossing
    };
}

/// Reads a polygon from `((x0,y0),...,(xn,yn))`, from the points with no
/// parentheses around them, or from the older `(x0,y0,...,xn,yn)`.
fn poly_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let npts = pair_count(str, DELIM);
    if npts <= 0 {
        return Err(invalid_input_syntax("polygon", str));
    }
    let npts = check_point_count(npts, POLYGON_OFFSET_OF_P)?;
    let mut bytes = new_polygon(npts);
    path_decode(
        str,
        false,
        npts,
        &mut |point| push_point(&mut bytes, point),
        None,
        "polygon",
        str,
    )?;
    Ok(polygon_with_bound_box(bytes))
}

fn poly_out(call: &Call<'_>) -> Result<Value> {
    let poly = get_polygon(call.datum(0));
    Ok(datum::cstring(path_encode(
        PathDelim::Closed,
        poly.p.iter(),
        extra_float_digits(call),
    )))
}

/// The binary form is the count of points (int32) and the points. It does
/// not have the bounding box.
fn poly_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let npts = recv_point_count(&mut buf, POLYGON_OFFSET_OF_P, "polygon")?;
    let mut bytes = new_polygon(npts.min(buf.remaining() / POINT_LEN));
    recv_points(&mut buf, npts, &mut bytes)?;
    Ok(polygon_with_bound_box(bytes))
}

fn poly_send(call: &Call<'_>) -> Result<Value> {
    let poly = get_polygon(call.datum(0));
    let mut buf = Vec::with_capacity(4 + poly.p.len() * POINT_LEN);
    send_points(&mut buf, poly.p);
    Ok(datum::bytea(buf))
}

predicates! {
    // The next eight compare the bounding boxes, and without EPSILON.
    poly_left(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.high.x < polyb.boundbox.low.x;
    poly_overleft(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.high.x <= polyb.boundbox.high.x;
    poly_right(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.low.x > polyb.boundbox.high.x;
    poly_overright(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.low.x >= polyb.boundbox.low.x;
    poly_below(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.high.y < polyb.boundbox.low.y;
    poly_overbelow(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.high.y <= polyb.boundbox.high.y;
    poly_above(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.low.y > polyb.boundbox.high.y;
    poly_overabove(polya: get_polygon, polyb: get_polygon) =
        polya.boundbox.low.y >= polyb.boundbox.low.y;
    // Do the polygons have the same points, in the same order or in the
    // opposite order, from any first point?
    poly_same(polya: get_polygon, polyb: get_polygon) =
        polya.p.len() == polyb.p.len() && plist_same(polya.p, polyb.p);
    poly_overlap(polya: get_polygon, polyb: get_polygon) =
        poly_overlap_internal(&polya, &polyb)?;
    poly_contain_pt(poly: get_polygon, p: get_point) = point_inside(&p, poly.p)? != 0;
    pt_contained_poly(p: get_point, poly: get_polygon) = point_inside(&p, poly.p)? != 0;
}

fn poly_contain(call: &Call<'_>) -> Result<Value> {
    let polya = get_polygon(call.datum(0));
    let polyb = get_polygon(call.datum(1));
    Ok(datum::bool(poly_contain_poly(
        &polya,
        &polyb,
        &StackDepth::of(call),
    )?))
}

fn poly_contained(call: &Call<'_>) -> Result<Value> {
    let polya = get_polygon(call.datum(0));
    let polyb = get_polygon(call.datum(1));
    Ok(datum::bool(poly_contain_poly(
        &polyb,
        &polya,
        &StackDepth::of(call),
    )?))
}

fn poly_distance(call: &Call<'_>) -> Result<Value> {
    let polya = get_polygon(call.datum(0));
    let polyb = get_polygon(call.datum(1));

    // The distance of the edges is not the answer when one polygon is
    // inside the other.
    if poly_overlap_internal(&polya, &polyb)? {
        return Ok(datum::float8(0.0));
    }

    // For polygons that do not overlap, the distance is that of two closed
    // paths. See path_distance.
    let mut min = None;
    for seg1 in closed_segments(polya.p) {
        for seg2 in closed_segments(polyb.p) {
            let tmp = lseg_closept_lseg(None, &seg1, &seg2)?;
            if min.is_none_or(|min| float8_lt(tmp, min)) {
                min = Some(tmp);
            }
        }
    }
    Ok(min.map_or(Value::Null, datum::float8))
}

fn construct_point(call: &Call<'_>) -> Result<Value> {
    Ok(point_datum(Point {
        x: call.float8(0),
        y: call.float8(1),
    }))
}

fn point_add(call: &Call<'_>) -> Result<Value> {
    let p1 = get_point(call.datum(0));
    let p2 = get_point(call.datum(1));
    Ok(point_datum(point_add_point(&p1, &p2)?))
}

fn point_sub(call: &Call<'_>) -> Result<Value> {
    let p1 = get_point(call.datum(0));
    let p2 = get_point(call.datum(1));
    Ok(point_datum(point_sub_point(&p1, &p2)?))
}

/// Multiplies two points as complex numbers: a rotation and a scaling.
fn point_mul(call: &Call<'_>) -> Result<Value> {
    let p1 = get_point(call.datum(0));
    let p2 = get_point(call.datum(1));
    Ok(point_datum(point_mul_point(&p1, &p2)?))
}

fn point_div(call: &Call<'_>) -> Result<Value> {
    let p1 = get_point(call.datum(0));
    let p2 = get_point(call.datum(1));
    Ok(point_datum(point_div_point(&p1, &p2)?))
}

fn points_box(call: &Call<'_>) -> Result<Value> {
    let p1 = get_point(call.datum(0));
    let p2 = get_point(call.datum(1));
    Ok(box_datum(box_construct(&p1, &p2)))
}

fn box_add(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    let p = get_point(call.datum(1));
    Ok(box_datum(GeoBox {
        high: point_add_point(&geo_box.high, &p)?,
        low: point_add_point(&geo_box.low, &p)?,
    }))
}

fn box_sub(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    let p = get_point(call.datum(1));
    Ok(box_datum(GeoBox {
        high: point_sub_point(&geo_box.high, &p)?,
        low: point_sub_point(&geo_box.low, &p)?,
    }))
}

fn box_mul(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    let p = get_point(call.datum(1));
    let high = point_mul_point(&geo_box.high, &p)?;
    let low = point_mul_point(&geo_box.low, &p)?;
    Ok(box_datum(box_construct(&high, &low)))
}

fn box_div(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    let p = get_point(call.datum(1));
    let high = point_div_point(&geo_box.high, &p)?;
    let low = point_div_point(&geo_box.low, &p)?;
    Ok(box_datum(box_construct(&high, &low)))
}

/// The box with no area at a point.
fn point_box(call: &Call<'_>) -> Result<Value> {
    let pt = get_point(call.datum(0));
    Ok(box_datum(GeoBox { high: pt, low: pt }))
}

/// The smallest box that has both boxes in it.
fn boxes_bound_box(call: &Call<'_>) -> Result<Value> {
    let box1 = get_box(call.datum(0));
    let box2 = get_box(call.datum(1));
    Ok(box_datum(GeoBox {
        high: Point {
            x: float8_max(box1.high.x, box2.high.x),
            y: float8_max(box1.high.y, box2.high.y),
        },
        low: Point {
            x: float8_min(box1.low.x, box2.low.x),
            y: float8_min(box1.low.y, box2.low.y),
        },
    }))
}

/// Joins two open paths, or gives NULL when one of them is closed.
fn path_add(call: &Call<'_>) -> Result<Value> {
    let p1 = get_path(call.datum(0));
    let p2 = get_path(call.datum(1));
    if p1.closed || p2.closed {
        return Ok(Value::Null);
    }
    check_path_add_point_count(p1.p.len(), p2.p.len())?;
    let mut bytes = new_path(p1.closed, p1.p.len() + p2.p.len());
    bytes.extend_from_slice(p1.p.bytes);
    bytes.extend_from_slice(p2.p.bytes);
    Ok(datum::bytea(bytes))
}

fn path_add_pt(call: &Call<'_>) -> Result<Value> {
    map_path(call, point_add_point)
}

fn path_sub_pt(call: &Call<'_>) -> Result<Value> {
    map_path(call, point_sub_point)
}

fn path_mul_pt(call: &Call<'_>) -> Result<Value> {
    map_path(call, point_mul_point)
}

fn path_div_pt(call: &Call<'_>) -> Result<Value> {
    map_path(call, point_div_point)
}

fn path_poly(call: &Call<'_>) -> Result<Value> {
    let path = get_path(call.datum(0));
    // Other functions give NULL for a path of the wrong kind.
    if !path.closed {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "open path cannot be converted to polygon",
        ));
    }
    let mut bytes = new_polygon(path.p.len());
    bytes.extend_from_slice(path.p.bytes);
    Ok(polygon_with_bound_box(bytes))
}

fn poly_npoints(call: &Call<'_>) -> Result<Value> {
    Ok(npoints_datum(get_polygon(call.datum(0)).p))
}

fn poly_center(call: &Call<'_>) -> Result<Value> {
    let poly = get_polygon(call.datum(0));
    Ok(point_datum(poly_to_circle(&poly)?.center))
}

fn poly_box(call: &Call<'_>) -> Result<Value> {
    Ok(box_datum(get_polygon(call.datum(0)).boundbox))
}

/// The polygon of the four corners of a box.
fn box_poly(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    let (low, high) = (geo_box.low, geo_box.high);
    let points = [
        low,
        Point {
            x: low.x,
            y: high.y,
        },
        high,
        Point {
            x: high.x,
            y: low.y,
        },
    ];
    // The bounding box is not that of make_bound_box here.
    Ok(polygon_datum(&box_construct(&high, &low), &points))
}

fn poly_path(call: &Call<'_>) -> Result<Value> {
    let poly = get_polygon(call.datum(0));
    let mut bytes = new_path(true, poly.p.len());
    bytes.extend_from_slice(poly.p.bytes);
    Ok(datum::bytea(bytes))
}

/// Reads a circle from `<(x,y),r>`, `((x,y),r)`, `(x,y),r` or `x,y,r`.
fn circle_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let invalid_syntax = || invalid_input_syntax("circle", str);

    let mut s = skip_spaces(str);
    let mut depth = 0;
    if peek(s) == LDELIM_C {
        depth += 1;
        s = &s[1..];
    } else if peek(s) == LDELIM {
        // Of two left parentheses, the first one is around the circle.
        let cp = skip_spaces(&s[1..]);
        if peek(cp) == LDELIM {
            depth += 1;
            s = cp;
        }
    }

    // pair_decode reads the parentheses around the pair, if any.
    let center = pair_decode(s, Some(&mut s), "circle", str)?;
    if peek(s) == DELIM {
        s = &s[1..];
    }
    let radius = single_decode(s, Some(&mut s), "circle", str)?;
    // A NaN passes this test.
    if radius < 0.0 {
        return Err(invalid_syntax());
    }

    while depth > 0 {
        if peek(s) == RDELIM || (peek(s) == RDELIM_C && depth == 1) {
            depth -= 1;
            s = skip_spaces(&s[1..]);
        } else {
            return Err(invalid_syntax());
        }
    }
    if !s.is_empty() {
        return Err(invalid_syntax());
    }
    Ok(circle_datum(Circle { center, radius }))
}

fn circle_out(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    let extra_float_digits = extra_float_digits(call);
    let mut str = String::new();
    str.push(char::from(LDELIM_C));
    str.push(char::from(LDELIM));
    pair_encode(
        circle.center.x,
        circle.center.y,
        &mut str,
        extra_float_digits,
    );
    str.push(char::from(RDELIM));
    str.push(char::from(DELIM));
    single_encode(circle.radius, &mut str, extra_float_digits);
    str.push(char::from(RDELIM_C));
    Ok(datum::cstring(str))
}

fn circle_recv(call: &Call<'_>) -> Result<Value> {
    let mut buf = Message::new(call.bytea(0));
    let circle = Circle {
        center: Point {
            x: pq_getmsgfloat8(&mut buf)?,
            y: pq_getmsgfloat8(&mut buf)?,
        },
        radius: pq_getmsgfloat8(&mut buf)?,
    };
    // A NaN passes this test.
    if circle.radius < 0.0 {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            "invalid radius in external \"circle\" value",
        ));
    }
    Ok(circle_datum(circle))
}

fn circle_send(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    Ok(send_floats(&[
        circle.center.x,
        circle.center.y,
        circle.radius,
    ]))
}

predicates! {
    // Two radii that are NaN are equal here, so that a search finds such
    // a circle.
    circle_same(circle1: get_circle, circle2: get_circle) =
        ((circle1.radius.is_nan() && circle2.radius.is_nan())
            || fp_eq(circle1.radius, circle2.radius))
            && point_eq_point(&circle1.center, &circle2.center);
    circle_overlap(circle1: get_circle, circle2: get_circle) = fp_le(
        point_dt(&circle1.center, &circle2.center)?,
        float8_pl(circle1.radius, circle2.radius)?,
    );
    // Is the right edge of circle1 at or left of the right edge of
    // circle2?
    circle_overleft(circle1: get_circle, circle2: get_circle) = fp_le(
        float8_pl(circle1.center.x, circle1.radius)?,
        float8_pl(circle2.center.x, circle2.radius)?,
    );
    circle_left(circle1: get_circle, circle2: get_circle) = fp_lt(
        float8_pl(circle1.center.x, circle1.radius)?,
        float8_mi(circle2.center.x, circle2.radius)?,
    );
    circle_right(circle1: get_circle, circle2: get_circle) = fp_gt(
        float8_mi(circle1.center.x, circle1.radius)?,
        float8_pl(circle2.center.x, circle2.radius)?,
    );
    // Is the left edge of circle1 at or right of the left edge of
    // circle2?
    circle_overright(circle1: get_circle, circle2: get_circle) = fp_ge(
        float8_mi(circle1.center.x, circle1.radius)?,
        float8_mi(circle2.center.x, circle2.radius)?,
    );
    circle_contained(circle1: get_circle, circle2: get_circle) = fp_le(
        point_dt(&circle1.center, &circle2.center)?,
        float8_mi(circle2.radius, circle1.radius)?,
    );
    circle_contain(circle1: get_circle, circle2: get_circle) = fp_le(
        point_dt(&circle1.center, &circle2.center)?,
        float8_mi(circle1.radius, circle2.radius)?,
    );
    circle_below(circle1: get_circle, circle2: get_circle) = fp_lt(
        float8_pl(circle1.center.y, circle1.radius)?,
        float8_mi(circle2.center.y, circle2.radius)?,
    );
    circle_above(circle1: get_circle, circle2: get_circle) = fp_gt(
        float8_mi(circle1.center.y, circle1.radius)?,
        float8_pl(circle2.center.y, circle2.radius)?,
    );
    // Is the upper edge of circle1 at or below the upper edge of circle2?
    circle_overbelow(circle1: get_circle, circle2: get_circle) = fp_le(
        float8_pl(circle1.center.y, circle1.radius)?,
        float8_pl(circle2.center.y, circle2.radius)?,
    );
    // Is the lower edge of circle1 at or above the lower edge of circle2?
    circle_overabove(circle1: get_circle, circle2: get_circle) = fp_ge(
        float8_mi(circle1.center.y, circle1.radius)?,
        float8_mi(circle2.center.y, circle2.radius)?,
    );
    // The next six compare the areas of the circles.
    circle_eq(circle1: get_circle, circle2: get_circle) =
        fp_eq(circle_ar(&circle1)?, circle_ar(&circle2)?);
    circle_ne(circle1: get_circle, circle2: get_circle) =
        fp_ne(circle_ar(&circle1)?, circle_ar(&circle2)?);
    circle_lt(circle1: get_circle, circle2: get_circle) =
        fp_lt(circle_ar(&circle1)?, circle_ar(&circle2)?);
    circle_gt(circle1: get_circle, circle2: get_circle) =
        fp_gt(circle_ar(&circle1)?, circle_ar(&circle2)?);
    circle_le(circle1: get_circle, circle2: get_circle) =
        fp_le(circle_ar(&circle1)?, circle_ar(&circle2)?);
    circle_ge(circle1: get_circle, circle2: get_circle) =
        fp_ge(circle_ar(&circle1)?, circle_ar(&circle2)?);
    circle_contain_pt(circle: get_circle, point: get_point) =
        point_dt(&circle.center, &point)? <= circle.radius;
    pt_contained_circle(point: get_point, circle: get_circle) =
        point_dt(&circle.center, &point)? <= circle.radius;
}

fn circle_add_pt(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    let point = get_point(call.datum(1));
    Ok(circle_datum(Circle {
        center: point_add_point(&circle.center, &point)?,
        radius: circle.radius,
    }))
}

fn circle_sub_pt(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    let point = get_point(call.datum(1));
    Ok(circle_datum(Circle {
        center: point_sub_point(&circle.center, &point)?,
        radius: circle.radius,
    }))
}

/// Multiplies the center by a point as complex numbers, and the radius by
/// the length of the point: a rotation and a scaling.
fn circle_mul_pt(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    let point = get_point(call.datum(1));
    Ok(circle_datum(Circle {
        center: point_mul_point(&circle.center, &point)?,
        radius: float8_mul(circle.radius, pg_hypot(point.x, point.y)?)?,
    }))
}

fn circle_div_pt(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    let point = get_point(call.datum(1));
    Ok(circle_datum(Circle {
        center: point_div_point(&circle.center, &point)?,
        radius: float8_div(circle.radius, pg_hypot(point.x, point.y)?)?,
    }))
}

fn circle_area(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(circle_ar(&get_circle(call.datum(0)))?))
}

fn circle_diameter(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    Ok(datum::float8(float8_mul(circle.radius, 2.0)?))
}

fn circle_radius(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(get_circle(call.datum(0)).radius))
}

distances! {
    // The distance between the edges of two circles, or zero when they
    // overlap.
    circle_distance(circle1: get_circle, circle2: get_circle) = not_negative(float8_mi(
        point_dt(&circle1.center, &circle2.center)?,
        float8_pl(circle1.radius, circle2.radius)?,
    )?);
    dist_pc(point: get_point, circle: get_circle) =
        not_negative(float8_mi(point_dt(&point, &circle.center)?, circle.radius)?);
    dist_cpoint(circle: get_circle, point: get_point) =
        not_negative(float8_mi(point_dt(&point, &circle.center)?, circle.radius)?);
}

fn circle_center(call: &Call<'_>) -> Result<Value> {
    Ok(point_datum(get_circle(call.datum(0)).center))
}

fn cr_circle(call: &Call<'_>) -> Result<Value> {
    Ok(circle_datum(Circle {
        center: get_point(call.datum(0)),
        radius: call.float8(1),
    }))
}

/// The box whose corners are on the circle.
fn circle_box(call: &Call<'_>) -> Result<Value> {
    let circle = get_circle(call.datum(0));
    let delta = float8_div(circle.radius, std::f64::consts::SQRT_2)?;
    // C computes the fields in this order.
    let high_x = float8_pl(circle.center.x, delta)?;
    let low_x = float8_mi(circle.center.x, delta)?;
    let high_y = float8_pl(circle.center.y, delta)?;
    let low_y = float8_mi(circle.center.y, delta)?;
    Ok(box_datum(GeoBox {
        high: Point {
            x: high_x,
            y: high_y,
        },
        low: Point { x: low_x, y: low_y },
    }))
}

/// The circle through the corners of a box.
fn box_circle(call: &Call<'_>) -> Result<Value> {
    let geo_box = get_box(call.datum(0));
    let center = Point {
        x: float8_div(float8_pl(geo_box.high.x, geo_box.low.x)?, 2.0)?,
        y: float8_div(float8_pl(geo_box.high.y, geo_box.low.y)?, 2.0)?,
    };
    let radius = point_dt(&center, &geo_box.high)?;
    Ok(circle_datum(Circle { center, radius }))
}

/// A polygon of `npts` points on a circle.
fn circle_poly(call: &Call<'_>) -> Result<Value> {
    let npts = call.int32(0);
    let circle = get_circle(call.datum(1));

    if fp_zero(circle.radius) {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "cannot convert circle with radius zero to polygon",
        ));
    }
    if npts < 2 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "must request at least 2 points",
        ));
    }
    let count = check_point_count(npts, POLYGON_OFFSET_OF_P)?;

    let mut bytes = new_polygon(count);
    let anglestep = float8_div(2.0 * std::f64::consts::PI, f64::from(npts))?;
    for i in 0..npts {
        let angle = float8_mul(anglestep, f64::from(i))?;
        push_point(
            &mut bytes,
            Point {
                x: float8_mi(circle.center.x, float8_mul(circle.radius, angle.cos())?)?,
                y: float8_pl(circle.center.y, float8_mul(circle.radius, angle.sin())?)?,
            },
        );
    }
    Ok(polygon_with_bound_box(bytes))
}

fn poly_circle(call: &Call<'_>) -> Result<Value> {
    Ok(circle_datum(poly_to_circle(&get_polygon(call.datum(0)))?))
}

/// Whether the path `value` is closed or not, with the same points:
/// `path_close` and `path_open`.
fn with_closed(value: &Value, closed: bool) -> Value {
    // The reader tests the form of the value.
    let _ = get_path(value);
    let mut bytes = get_blob(value, "path").to_vec();
    set_closed(&mut bytes, closed);
    datum::bytea(bytes)
}

/// The path of a call with `op` applied to each point and to the point
/// that is the second argument: `path_add_pt` and the functions like it.
fn map_path(call: &Call<'_>, op: fn(&Point, &Point) -> Result<Point>) -> Result<Value> {
    let path = get_path(call.datum(0));
    let point = get_point(call.datum(1));
    let mut bytes = new_path(path.closed, path.p.len());
    for p in path.p.iter() {
        push_point(&mut bytes, op(&p, &point)?);
    }
    Ok(datum::bytea(bytes))
}

/// The count of points of a path or a polygon as an `int4`.
fn npoints_datum(points: Points<'_>) -> Value {
    datum::int32(i32::try_from(points.len()).expect("the count of points is an int32"))
}

/// The segments of a path in the order of the C loops: the segment that
/// ends at each point. A closed path has a segment from its last point to
/// its first point, and that segment is the first one.
fn path_segments<'a>(path: &Path<'a>) -> impl Iterator<Item = Lseg> + 'a {
    let points = path.p;
    let first = usize::from(!path.closed);
    (first..points.len()).map(move |i| {
        let iprev = if i > 0 { i - 1 } else { points.len() - 1 };
        statlseg_construct(&points.get(iprev), &points.get(i))
    })
}

/// The edges of a polygon in the order of [path_segments] for a closed
/// path.
fn closed_segments(points: Points<'_>) -> impl Iterator<Item = Lseg> + '_ {
    path_segments(&Path {
        closed: true,
        p: points,
    })
}

/// `poly_overlap_internal`: whether two polygons overlap.
fn poly_overlap_internal(polya: &Polygon<'_>, polyb: &Polygon<'_>) -> Result<bool> {
    // A quick test with the bounding boxes.
    if !box_ov(&polya.boundbox, &polyb.boundbox) {
        return Ok(false);
    }

    // Look for two edges that cross.
    let mut sa = Lseg {
        p: [polya.p.last(), Point::default()],
    };
    for pa in polya.p.iter() {
        sa.p[1] = pa;
        let mut sb = Lseg {
            p: [polyb.p.last(), Point::default()],
        };
        for pb in polyb.p.iter() {
            sb.p[1] = pb;
            if lseg_interpt_lseg(None, &sa, &sb)? {
                return Ok(true);
            }
            sb.p[0] = sb.p[1];
        }
        sa.p[0] = sa.p[1];
    }

    // No edges cross. One polygon can be inside the other, and then one
    // point of it is inside the other.
    Ok(
        point_inside(&polya.p.get(0), polyb.p)? != 0
            || point_inside(&polyb.p.get(0), polya.p)? != 0,
    )
}

/// `poly_contain_poly`: whether the first polygon contains the second.
/// `max_depth` is the limit of [lseg_inside_poly].
fn poly_contain_poly(
    contains_poly: &Polygon<'_>,
    contained_poly: &Polygon<'_>,
    max_depth: &StackDepth,
) -> Result<bool> {
    // A quick test with the bounding boxes.
    if !box_contain_box(&contains_poly.boundbox, &contained_poly.boundbox) {
        return Ok(false);
    }
    let mut s0 = contained_poly.p.last();
    for s1 in contained_poly.p.iter() {
        if !lseg_inside_poly(&s0, &s1, contains_poly, 0, max_depth)? {
            return Ok(false);
        }
        s0 = s1;
    }
    Ok(true)
}

/// One call of the C function `lseg_inside_poly` that has not ended: the
/// segment `t`, and where its loop over the edges of the polygon is.
struct InsideCall {
    t: Lseg,
    /// The first point of the edge `i`: `s.p[0]`.
    s0: Point,
    /// The next edge of the loop. It ends at the point `i` of the polygon.
    i: usize,
    /// Whether `t` crossed an edge.
    intersection: bool,
    /// The count of calls of `lseg_inside_poly` that are on the C stack
    /// while this one runs, with this one.
    depth: usize,
}

/// `lseg_inside_poly`: whether the segment from `a` to `b` is in the
/// polygon. The function tests the edges of the polygon from the edge that
/// ends at the point `start`.
///
/// The C function calls itself, and it calls `touched_lseg_inside_poly`,
/// which calls it back. A polygon of many points can make as many calls
/// inside each other as it has points. Here the calls that have not ended
/// are in a list, so the depth does not use the stack of the thread.
///
/// A call that returns false makes each caller return false at once. So
/// the answer is false when one call returns false, and no caller needs
/// the answer of a call that returns true.
fn lseg_inside_poly(
    a: &Point,
    b: &Point,
    poly: &Polygon<'_>,
    start: usize,
    max_depth: &StackDepth,
) -> Result<bool> {
    let npts = poly.p.len();
    let new_call = |a: Point, b: Point, start: usize, depth: usize| InsideCall {
        t: Lseg { p: [a, b] },
        s0: poly.p.get(if start == 0 { npts - 1 } else { start - 1 }),
        i: start,
        intersection: false,
        depth,
    };

    // The last call of the list runs. A call that calls another one goes
    // back to the list first, and continues when the other one has ended.
    let mut calls = vec![new_call(*a, *b, start, 1)];
    'calls: while let Some(mut call) = calls.pop() {
        // check_stack_depth() at the start of the C function. For a call
        // that continues, the test passed before.
        max_depth.check(call.depth)?;
        let t = call.t;

        while call.i < npts {
            let i = call.i;
            let s = Lseg {
                p: [call.s0, poly.p.get(i)],
            };
            call.s0 = s.p[1];
            call.i = i + 1;

            let touched = if lseg_contain_point(&s, &t.p[0])? {
                if lseg_contain_point(&s, &t.p[1])? {
                    // The edge contains t.
                    continue 'calls;
                }
                touched_lseg_inside_poly(&t.p[0], &t.p[1], &s)?
            } else if lseg_contain_point(&s, &t.p[1])? {
                touched_lseg_inside_poly(&t.p[1], &t.p[0], &s)?
            } else {
                let mut interpt = Point::default();
                if lseg_interpt_lseg(Some(&mut interpt), &t, &s)? {
                    // t crosses the edge. Each part of t must be in the
                    // polygon: first the part from t.p[0], then the other.
                    call.intersection = true;
                    let depth = call.depth + 1;
                    calls.push(call);
                    calls.push(new_call(t.p[1], interpt, i + 1, depth));
                    calls.push(new_call(t.p[0], interpt, i + 1, depth));
                    continue 'calls;
                }
                None
            };
            if let Some((a, b)) = touched {
                let depth = call.depth + 1;
                calls.push(call);
                calls.push(new_call(a, b, i + 1, depth));
                continue 'calls;
            }
        }

        if !call.intersection {
            // t crosses no edge, so it is all inside or all outside. Its
            // middle point says which. With a crossing, the calls for the
            // parts of t gave the answer.
            let p = Point {
                x: float8_div(float8_pl(t.p[0].x, t.p[1].x)?, 2.0)?,
                y: float8_div(float8_pl(t.p[0].y, t.p[1].y)?, 2.0)?,
            };
            if point_inside(&p, poly.p)? == 0 {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// `touched_lseg_inside_poly`: for a segment from `a` to `b` whose point
/// `a` is on the edge `s` and whose point `b` is not, the segment that
/// `lseg_inside_poly` must test next. None when there is nothing to test
/// here: the segment is not along `s`, and the caller's other tests say
/// whether it is in the polygon.
fn touched_lseg_inside_poly(a: &Point, b: &Point, s: &Lseg) -> Result<Option<(Point, Point)>> {
    let t = Lseg { p: [*a, *b] };
    if point_eq_point(a, &s.p[0]) {
        if lseg_contain_point(&t, &s.p[1])? {
            return Ok(Some((*b, s.p[1])));
        }
    } else if point_eq_point(a, &s.p[1]) {
        if lseg_contain_point(&t, &s.p[0])? {
            return Ok(Some((*b, s.p[0])));
        }
    } else if lseg_contain_point(&t, &s.p[0])? {
        return Ok(Some((*b, s.p[0])));
    } else if lseg_contain_point(&t, &s.p[1])? {
        return Ok(Some((*b, s.p[1])));
    }
    Ok(None)
}

/// The limit of the calls of `lseg_inside_poly` inside each other.
struct StackDepth {
    /// The setting `max_stack_depth`, in kilobytes.
    max_stack_depth: usize,
}

impl StackDepth {
    /// The bytes of stack that one call of `lseg_inside_poly` uses in the
    /// reference build of PostgreSQL (gcc on aarch64). The call from
    /// `touched_lseg_inside_poly` is a jump there, and uses no more.
    const FRAME_SIZE: usize = 224;

    /// The setting `max_stack_depth` of the session, or the 2 megabytes
    /// that PostgreSQL starts with.
    fn of(call: &Call<'_>) -> Self {
        let max_stack_depth = match call.session().setting("max_stack_depth") {
            Some(value) => kilobytes(&value),
            None => 2048,
        };
        Self { max_stack_depth }
    }

    /// `check_stack_depth` for a call of `lseg_inside_poly` at the depth
    /// `depth`, where the first call has the depth 1.
    ///
    /// FIXME(pg-stack-depth): PostgreSQL measures the stack of the server
    /// process and fails when it is deeper than `max_stack_depth`. The
    /// port has no stack to measure, because its calls are in a list. It
    /// counts the bytes that the calls use in the reference build. It
    /// does not count the stack that the executor uses below the first
    /// call, which depends on the statement, so the port accepts a few
    /// more calls than PostgreSQL. A rule of Turso for the depth of a
    /// recursion would replace this count.
    fn check(&self, depth: usize) -> Result<()> {
        if depth * Self::FRAME_SIZE > self.max_stack_depth * 1024 {
            return Err(
                Report::new(ERRCODE_STATEMENT_TOO_COMPLEX, "stack depth limit exceeded")
                    .hint(format!(
                    "Increase the configuration parameter \"max_stack_depth\" (currently {}kB), \
                     after ensuring the platform's stack depth limit is adequate.",
                    self.max_stack_depth
                ))
                    .into(),
            );
        }
        Ok(())
    }
}

/// The count of kilobytes of a setting of memory as `SHOW` gives it: a
/// number and the unit `kB`, `MB` or `GB`.
fn kilobytes(value: &str) -> usize {
    let digits = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let number: usize = digits
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("{value} is not a setting of memory"));
    match &value[digits.len()..] {
        "" | "kB" => number,
        "MB" => number * 1024,
        "GB" => number * 1024 * 1024,
        unit => panic!("{unit} is not a unit of max_stack_depth"),
    }
}

/// `dist_cpoly_internal`: the distance between a circle and a polygon.
fn dist_cpoly_internal(circle: &Circle, poly: &Polygon<'_>) -> Result<f64> {
    // The distance to the center, less the radius.
    Ok(not_negative(float8_mi(
        dist_ppoly_internal(&circle.center, poly)?,
        circle.radius,
    )?))
}

/// `dist_ppoly_internal`: the distance between a point and a polygon.
fn dist_ppoly_internal(pt: &Point, poly: &Polygon<'_>) -> Result<f64> {
    if point_inside(pt, poly.p)? != 0 {
        return Ok(0.0);
    }

    // Start with the edge between the first point and the last point.
    let mut seg = statlseg_construct(&poly.p.get(0), &poly.p.last());
    let mut result = lseg_closept_point(None, &seg, pt)?;

    // Then the other edges.
    for i in 0..poly.p.len() - 1 {
        seg = statlseg_construct(&poly.p.get(i), &poly.p.get(i + 1));
        let d = lseg_closept_point(None, &seg, pt)?;
        if float8_lt(d, result) {
            result = d;
        }
    }
    Ok(result)
}

/// `dist_ppath_internal`: the least distance between a point and a segment
/// of a path. It is zero for a path with no segment.
fn dist_ppath_internal(pt: &Point, path: &Path<'_>) -> Result<f64> {
    let mut result = None;
    for lseg in path_segments(path) {
        let tmp = lseg_closept_point(None, &lseg, pt)?;
        if result.is_none_or(|result| float8_lt(tmp, result)) {
            result = Some(tmp);
        }
    }
    Ok(result.unwrap_or(0.0))
}

/// `box_closept_lseg`: the distance between a box and a line segment. With
/// `result`, the point in or on the box that is nearest to the segment goes
/// there.
fn box_closept_lseg(mut result: Option<&mut Point>, geo_box: &GeoBox, lseg: &Lseg) -> Result<f64> {
    if box_interpt_lseg(result.as_deref_mut(), geo_box, lseg)? {
        return Ok(0.0);
    }

    // The least distance to a side of the box.
    let [first, others @ ..] = box_sides(geo_box);
    let mut dist = lseg_closept_lseg(result.as_deref_mut(), &first, lseg)?;
    for bseg in &others {
        let mut closept = Point::default();
        let d = lseg_closept_lseg(Some(&mut closept), bseg, lseg)?;
        if float8_lt(d, dist) {
            dist = d;
            if let Some(result) = result.as_deref_mut() {
                *result = closept;
            }
        }
    }
    Ok(dist)
}

/// `box_interpt_lseg`: whether a line segment and a box have a common
/// point. A segment inside the box has.
///
/// With `result`, when the box of the segment overlaps the box, the point
/// of the segment that is nearest to the center of the box goes there. The
/// choice is arbitrary: a segment that crosses the box has two points on
/// its sides.
fn box_interpt_lseg(result: Option<&mut Point>, geo_box: &GeoBox, lseg: &Lseg) -> Result<bool> {
    let lbox = GeoBox {
        low: Point {
            x: float8_min(lseg.p[0].x, lseg.p[1].x),
            y: float8_min(lseg.p[0].y, lseg.p[1].y),
        },
        high: Point {
            x: float8_max(lseg.p[0].x, lseg.p[1].x),
            y: float8_max(lseg.p[0].y, lseg.p[1].y),
        },
    };

    // The boxes are not near each other, so nothing crosses.
    if !box_ov(&lbox, geo_box) {
        return Ok(false);
    }

    if let Some(result) = result {
        let point = box_cn(geo_box)?;
        lseg_closept_point(Some(result), lseg, &point)?;
    }

    // An end of the segment is in the box.
    if box_contain_point(geo_box, &lseg.p[0]) || box_contain_point(geo_box, &lseg.p[1]) {
        return Ok(true);
    }

    // The segment crosses a side of the box.
    for bseg in &box_sides(geo_box) {
        if lseg_interpt_lseg(None, bseg, lseg)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `box_closept_point`: the distance between a box and a point. With
/// `result`, the point in or on the box that is nearest to `pt` goes
/// there.
fn box_closept_point(mut result: Option<&mut Point>, geo_box: &GeoBox, pt: &Point) -> Result<f64> {
    if box_contain_point(geo_box, pt) {
        if let Some(result) = result {
            *result = *pt;
        }
        return Ok(0.0);
    }

    // The least distance to a side of the box.
    let [first, others @ ..] = box_sides(geo_box);
    let mut dist = lseg_closept_point(result.as_deref_mut(), &first, pt)?;
    for lseg in &others {
        let mut closept = Point::default();
        let d = lseg_closept_point(Some(&mut closept), lseg, pt)?;
        if float8_lt(d, dist) {
            dist = d;
            if let Some(result) = result.as_deref_mut() {
                *result = closept;
            }
        }
    }
    Ok(dist)
}

/// The four sides of a box, in the order in which the C functions test
/// them and with their points in the order of the C code: the left side
/// from the low corner, the upper side from the high corner, the lower
/// side from the low corner and the right side from the high corner.
fn box_sides(geo_box: &GeoBox) -> [Lseg; 4] {
    let upper_left = Point {
        x: geo_box.low.x,
        y: geo_box.high.y,
    };
    let lower_right = Point {
        x: geo_box.high.x,
        y: geo_box.low.y,
    };
    [
        statlseg_construct(&geo_box.low, &upper_left),
        statlseg_construct(&geo_box.high, &upper_left),
        statlseg_construct(&geo_box.low, &lower_right),
        statlseg_construct(&geo_box.high, &lower_right),
    ]
}

/// `lseg_closept_lseg`: the distance between two line segments. With
/// `result`, the point of `on_lseg` that is nearest to `to_lseg` goes
/// there.
fn lseg_closept_lseg(
    mut result: Option<&mut Point>,
    on_lseg: &Lseg,
    to_lseg: &Lseg,
) -> Result<f64> {
    // The segments cross.
    if lseg_interpt_lseg(result.as_deref_mut(), on_lseg, to_lseg)? {
        return Ok(0.0);
    }

    // The nearest of the points of on_lseg that are nearest to an end of
    // to_lseg.
    let mut dist = lseg_closept_point(result.as_deref_mut(), on_lseg, &to_lseg.p[0])?;
    let mut point = Point::default();
    let d = lseg_closept_point(Some(&mut point), on_lseg, &to_lseg.p[1])?;
    if float8_lt(d, dist) {
        dist = d;
        if let Some(result) = result.as_deref_mut() {
            *result = point;
        }
    }

    // An end of on_lseg can be nearer.
    for end in &on_lseg.p {
        let d = lseg_closept_point(None, to_lseg, end)?;
        if float8_lt(d, dist) {
            dist = d;
            if let Some(result) = result.as_deref_mut() {
                *result = *end;
            }
        }
    }
    Ok(dist)
}

/// `lseg_closept_point`: the distance between a line segment and a point.
/// With `result`, the point of the segment that is nearest to `pt` goes
/// there.
fn lseg_closept_point(result: Option<&mut Point>, lseg: &Lseg, pt: &Point) -> Result<f64> {
    // The line through the point that is perpendicular to the segment.
    let tmp = line_construct(pt, point_invsl(&lseg.p[0], &lseg.p[1])?)?;
    let mut closept = Point::default();
    lseg_closept_line(Some(&mut closept), lseg, &tmp)?;
    if let Some(result) = result {
        *result = closept;
    }
    point_dt(&closept, pt)
}

/// `lseg_closept_line`: the distance between a line segment and a line.
/// With `result`, the point of the segment that is nearest to the line
/// goes there.
///
/// Sometimes no point is the nearest one: the segment is parallel to the
/// line, its ends are equal, or a coordinate is a NaN or an infinity. The
/// second end of the segment is then the likely result.
fn lseg_closept_line(mut result: Option<&mut Point>, lseg: &Lseg, line: &Line) -> Result<f64> {
    if lseg_interpt_line(result.as_deref_mut(), lseg, line)? {
        return Ok(0.0);
    }

    let dist1 = line_closept_point(None, line, &lseg.p[0])?;
    let dist2 = line_closept_point(None, line, &lseg.p[1])?;
    let (end, dist) = if dist1 < dist2 {
        (lseg.p[0], dist1)
    } else {
        (lseg.p[1], dist2)
    };
    if let Some(result) = result {
        *result = end;
    }
    Ok(dist)
}

/// `lseg_interpt_lseg`: whether two line segments cross. With `result`,
/// the point where they cross goes there.
fn lseg_interpt_lseg(result: Option<&mut Point>, l1: &Lseg, l2: &Lseg) -> Result<bool> {
    let tmp = line_construct(&l2.p[0], lseg_sl(l2)?)?;
    let mut interpt = Point::default();
    if !lseg_interpt_line(Some(&mut interpt), l1, &tmp)? {
        return Ok(false);
    }

    // The point is on l1 and on the line of l2. It must be on l2 too.
    if !lseg_contain_point(l2, &interpt)? {
        return Ok(false);
    }

    if let Some(result) = result {
        *result = interpt;
    }
    Ok(true)
}

/// `lseg_interpt_line`: whether a line segment crosses a line. With
/// `result`, the point where they cross goes there.
fn lseg_interpt_line(result: Option<&mut Point>, lseg: &Lseg, line: &Line) -> Result<bool> {
    // The line of the segment crosses the other line, or the segment does
    // not.
    let tmp = line_construct(&lseg.p[0], lseg_sl(lseg)?)?;
    let mut interpt = Point::default();
    if !line_interpt_line(Some(&mut interpt), &tmp, line)? {
        return Ok(false);
    }

    // The point where the lines cross must be on the segment.
    if !lseg_contain_point(lseg, &interpt)? {
        return Ok(false);
    }

    if let Some(result) = result {
        // An end of the segment that is equal to the point is the result,
        // without the error of the rounding.
        *result = if point_eq_point(&lseg.p[0], &interpt) {
            lseg.p[0]
        } else if point_eq_point(&lseg.p[1], &interpt) {
            lseg.p[1]
        } else {
            interpt
        };
    }
    Ok(true)
}

/// `line_closept_point`: the distance between a line and a point. With
/// `result`, the point of the line that is nearest to `point` goes there.
///
/// The result is a NaN when the perpendicular through the point does not
/// cross the line, which a NaN coordinate or a rounding can cause. `point`
/// goes to `result` then.
fn line_closept_point(result: Option<&mut Point>, line: &Line, point: &Point) -> Result<f64> {
    let tmp = line_construct(point, line_invsl(line)?)?;
    let mut closept = Point::default();
    if !line_interpt_line(Some(&mut closept), &tmp, line)? {
        if let Some(result) = result {
            *result = *point;
        }
        return Ok(f64::NAN);
    }

    if let Some(result) = result {
        *result = closept;
    }
    point_dt(&closept, point)
}

/// `line_interpt_line`: whether two lines cross. With `result`, the point
/// where they cross goes there.
///
/// Two lines that are the same line are parallel, and do not cross. Lines
/// with a NaN cross, at a point with a NaN, because a result of false says
/// that the lines are parallel.
fn line_interpt_line(result: Option<&mut Point>, l1: &Line, l2: &Line) -> Result<bool> {
    let (x, y);
    if !fp_zero(l1.b) {
        if fp_eq(l2.a, float8_mul(l1.a, float8_div(l2.b, l1.b)?)?) {
            return Ok(false);
        }
        x = float8_div(
            float8_mi(float8_mul(l1.b, l2.c)?, float8_mul(l2.b, l1.c)?)?,
            float8_mi(float8_mul(l1.a, l2.b)?, float8_mul(l2.a, l1.b)?)?,
        )?;
        y = float8_div(-float8_pl(float8_mul(l1.a, x)?, l1.c)?, l1.b)?;
    } else if !fp_zero(l2.b) {
        if fp_eq(l1.a, float8_mul(l2.a, float8_div(l1.b, l2.b)?)?) {
            return Ok(false);
        }
        x = float8_div(
            float8_mi(float8_mul(l2.b, l1.c)?, float8_mul(l1.b, l2.c)?)?,
            float8_mi(float8_mul(l2.a, l1.b)?, float8_mul(l1.a, l2.b)?)?,
        )?;
        y = float8_div(-float8_pl(float8_mul(l2.a, x)?, l2.c)?, l2.b)?;
    } else {
        return Ok(false);
    }

    if let Some(result) = result {
        *result = Point {
            x: positive_zero(x),
            y: positive_zero(y),
        };
    }
    Ok(true)
}

/// `line_construct`: the line through the point `pt` with the slope `m`.
fn line_construct(pt: &Point, m: f64) -> Result<Line> {
    Ok(if m.is_infinite() {
        // A vertical line: x = C.
        Line {
            a: -1.0,
            b: 0.0,
            c: pt.x,
        }
    } else if m == 0.0 {
        // A horizontal line: y = C.
        Line {
            a: 0.0,
            b: -1.0,
            c: pt.y,
        }
    } else {
        // mx - y + C = 0.
        Line {
            a: m,
            b: -1.0,
            c: positive_zero(float8_mi(pt.y, float8_mul(m, pt.x)?)?),
        }
    })
}

/// `x`, or zero with the positive sign when `x` is zero. C writes
/// `if (x == 0.0) x = 0.0;` because some expressions give a negative zero.
fn positive_zero(x: f64) -> f64 {
    if x == 0.0 {
        0.0
    } else {
        x
    }
}

/// `line_contain_point`: whether the point satisfies the equation of the
/// line.
fn line_contain_point(line: &Line, point: &Point) -> Result<bool> {
    Ok(fp_zero(float8_pl(
        float8_pl(float8_mul(line.a, point.x)?, float8_mul(line.b, point.y)?)?,
        line.c,
    )?))
}

/// `lseg_contain_point`: whether the point is on the line segment. It is
/// when its distances to the two ends have the length of the segment as
/// their sum.
fn lseg_contain_point(lseg: &Lseg, pt: &Point) -> Result<bool> {
    Ok(fp_eq(
        point_dt(pt, &lseg.p[0])? + point_dt(pt, &lseg.p[1])?,
        point_dt(&lseg.p[0], &lseg.p[1])?,
    ))
}

/// `line_sl`: the slope of a line.
fn line_sl(line: &Line) -> Result<f64> {
    if fp_zero(line.a) {
        return Ok(0.0);
    }
    if fp_zero(line.b) {
        return Ok(f64::INFINITY);
    }
    float8_div(line.a, -line.b)
}

/// `line_invsl`: the slope of the lines that are perpendicular to a line.
fn line_invsl(line: &Line) -> Result<f64> {
    if fp_zero(line.a) {
        return Ok(f64::INFINITY);
    }
    if fp_zero(line.b) {
        return Ok(0.0);
    }
    float8_div(line.b, line.a)
}

/// `lseg_sl`: the slope of a line segment.
fn lseg_sl(lseg: &Lseg) -> Result<f64> {
    point_sl(&lseg.p[0], &lseg.p[1])
}

/// `lseg_invsl`: the slope of the lines that are perpendicular to a line
/// segment.
fn lseg_invsl(lseg: &Lseg) -> Result<f64> {
    point_invsl(&lseg.p[0], &lseg.p[1])
}

/// `point_sl`: the slope of the line through two points. It is an infinity
/// for two equal points.
fn point_sl(pt1: &Point, pt2: &Point) -> Result<f64> {
    if fp_eq(pt1.x, pt2.x) {
        return Ok(f64::INFINITY);
    }
    if fp_eq(pt1.y, pt2.y) {
        return Ok(0.0);
    }
    float8_div(float8_mi(pt1.y, pt2.y)?, float8_mi(pt1.x, pt2.x)?)
}

/// `point_invsl`: the slope of the lines that are perpendicular to the
/// line through two points. It is zero for two equal points.
fn point_invsl(pt1: &Point, pt2: &Point) -> Result<f64> {
    if fp_eq(pt1.x, pt2.x) {
        return Ok(0.0);
    }
    if fp_eq(pt1.y, pt2.y) {
        return Ok(f64::INFINITY);
    }
    float8_div(float8_mi(pt1.x, pt2.x)?, float8_mi(pt2.y, pt1.y)?)
}

/// `statlseg_construct`: the line segment between two points.
fn statlseg_construct(pt1: &Point, pt2: &Point) -> Lseg {
    Lseg { p: [*pt1, *pt2] }
}

/// The code of `box_in` and `box_recv` that puts the larger x and the
/// larger y in the high corner.
fn reorder_corners(geo_box: &mut GeoBox) {
    if float8_lt(geo_box.high.x, geo_box.low.x) {
        std::mem::swap(&mut geo_box.high.x, &mut geo_box.low.x);
    }
    if float8_lt(geo_box.high.y, geo_box.low.y) {
        std::mem::swap(&mut geo_box.high.y, &mut geo_box.low.y);
    }
}

/// `box_construct`: the box with two points as opposite corners.
fn box_construct(pt1: &Point, pt2: &Point) -> GeoBox {
    let (high_x, low_x) = if float8_gt(pt1.x, pt2.x) {
        (pt1.x, pt2.x)
    } else {
        (pt2.x, pt1.x)
    };
    let (high_y, low_y) = if float8_gt(pt1.y, pt2.y) {
        (pt1.y, pt2.y)
    } else {
        (pt2.y, pt1.y)
    };
    GeoBox {
        high: Point {
            x: high_x,
            y: high_y,
        },
        low: Point { x: low_x, y: low_y },
    }
}

/// `box_contain_lseg`: whether the two ends of the segment are in the box
/// or on its border.
fn box_contain_lseg(geo_box: &GeoBox, lseg: &Lseg) -> bool {
    box_contain_point(geo_box, &lseg.p[0]) && box_contain_point(geo_box, &lseg.p[1])
}

/// `box_contain_point`: whether the point is in the box or on its border.
/// It does not use `EPSILON`.
fn box_contain_point(geo_box: &GeoBox, point: &Point) -> bool {
    geo_box.high.x >= point.x
        && geo_box.low.x <= point.x
        && geo_box.high.y >= point.y
        && geo_box.low.y <= point.y
}

/// `box_contain_box`: whether the second box is in the first box or on
/// its border.
fn box_contain_box(contains_box: &GeoBox, contained_box: &GeoBox) -> bool {
    fp_ge(contains_box.high.x, contained_box.high.x)
        && fp_le(contains_box.low.x, contained_box.low.x)
        && fp_ge(contains_box.high.y, contained_box.high.y)
        && fp_le(contains_box.low.y, contained_box.low.y)
}

/// `box_ov`: whether two boxes overlap.
fn box_ov(box1: &GeoBox, box2: &GeoBox) -> bool {
    fp_le(box1.low.x, box2.high.x)
        && fp_le(box2.low.x, box1.high.x)
        && fp_le(box1.low.y, box2.high.y)
        && fp_le(box2.low.y, box1.high.y)
}

/// `box_ar`: the area of a box.
fn box_ar(geo_box: &GeoBox) -> Result<f64> {
    float8_mul(box_wd(geo_box)?, box_ht(geo_box)?)
}

/// `box_cn`: the center of a box.
fn box_cn(geo_box: &GeoBox) -> Result<Point> {
    Ok(Point {
        x: float8_div(float8_pl(geo_box.high.x, geo_box.low.x)?, 2.0)?,
        y: float8_div(float8_pl(geo_box.high.y, geo_box.low.y)?, 2.0)?,
    })
}

/// `box_wd`: the width of a box.
fn box_wd(geo_box: &GeoBox) -> Result<f64> {
    float8_mi(geo_box.high.x, geo_box.low.x)
}

/// `box_ht`: the height of a box.
fn box_ht(geo_box: &GeoBox) -> Result<f64> {
    float8_mi(geo_box.high.y, geo_box.low.y)
}

/// `circle_ar`: the area of a circle.
fn circle_ar(circle: &Circle) -> Result<f64> {
    float8_mul(
        float8_mul(circle.radius, circle.radius)?,
        std::f64::consts::PI,
    )
}

/// `poly_to_circle`: the circle whose center is the mean of the points of
/// a polygon and whose radius is the mean of their distances to the
/// center.
fn poly_to_circle(poly: &Polygon<'_>) -> Result<Circle> {
    // C converts the count from an int to a double.
    let npts = poly.p.len() as f64;

    let mut center = Point { x: 0.0, y: 0.0 };
    for p in poly.p.iter() {
        center = point_add_point(&center, &p)?;
    }
    center.x = float8_div(center.x, npts)?;
    center.y = float8_div(center.y, npts)?;

    let mut radius = 0.0;
    for p in poly.p.iter() {
        radius = float8_pl(radius, point_dt(&p, &center)?)?;
    }
    radius = float8_div(radius, npts)?;
    Ok(Circle { center, radius })
}

/// `make_bound_box`: the smallest box that has the points in it.
fn make_bound_box(points: Points<'_>) -> GeoBox {
    let first = points.get(0);
    let (mut x1, mut y1) = (first.x, first.y);
    let (mut x2, mut y2) = (first.x, first.y);
    for p in points.iter().skip(1) {
        if float8_lt(p.x, x1) {
            x1 = p.x;
        }
        if float8_gt(p.x, x2) {
            x2 = p.x;
        }
        if float8_lt(p.y, y1) {
            y1 = p.y;
        }
        if float8_gt(p.y, y2) {
            y2 = p.y;
        }
    }
    GeoBox {
        high: Point { x: x2, y: y2 },
        low: Point { x: x1, y: y1 },
    }
}

/// The result of [lseg_crossing] for a segment that contains the point
/// (0,0): `POINT_ON_POLYGON`.
const POINT_ON_POLYGON: i32 = i32::MAX;

/// `point_inside`: 0 when the point is outside the polygon of the points
/// `plist`, 1 when it is inside, 2 when it is on an edge.
fn point_inside(p: &Point, plist: Points<'_>) -> Result<i32> {
    // The first point of the polygon, relative to the point.
    let first = plist.get(0);
    let x0 = float8_mi(first.x, p.x)?;
    let y0 = float8_mi(first.y, p.y)?;

    let (mut prev_x, mut prev_y) = (x0, y0);
    let mut total_cross = 0;
    for point in plist.iter().skip(1) {
        let x = float8_mi(point.x, p.x)?;
        let y = float8_mi(point.y, p.y)?;

        let cross = lseg_crossing(x, y, prev_x, prev_y)?;
        if cross == POINT_ON_POLYGON {
            return Ok(2);
        }
        total_cross += cross;

        prev_x = x;
        prev_y = y;
    }

    // The edge from the last point to the first point.
    let cross = lseg_crossing(x0, y0, prev_x, prev_y)?;
    if cross == POINT_ON_POLYGON {
        return Ok(2);
    }
    total_cross += cross;

    Ok(i32::from(total_cross != 0))
}

/// `lseg_crossing`: how the segment from (`prev_x`, `prev_y`) to (`x`,
/// `y`) crosses the positive X axis.
///
/// The result is 2 or -2 when the segment crosses the axis, with the sign
/// of the direction, 1 or -1 when one end is on the axis, 0 when both ends
/// are on the axis or the segment does not cross it, and
/// `POINT_ON_POLYGON` when the segment contains (0,0). The sum over the
/// edges of a polygon is not zero when (0,0) is inside it.
fn lseg_crossing(x: f64, y: f64, prev_x: f64, prev_y: f64) -> Result<i32> {
    if fp_zero(y) {
        // (x,y) is on the X axis.
        if fp_zero(x) {
            return Ok(POINT_ON_POLYGON);
        }
        if fp_gt(x, 0.0) {
            if fp_zero(prev_y) {
                // The two ends are on the X axis.
                return Ok(if fp_gt(prev_x, 0.0) {
                    0
                } else {
                    POINT_ON_POLYGON
                });
            }
            return Ok(if fp_lt(prev_y, 0.0) { 1 } else { -1 });
        }
        // x is negative: not on the positive X axis.
        if fp_zero(prev_y) {
            return Ok(if fp_lt(prev_x, 0.0) {
                0
            } else {
                POINT_ON_POLYGON
            });
        }
        return Ok(0);
    }

    // The direction in which the segment can cross the X axis.
    let y_sign = if fp_gt(y, 0.0) { 1 } else { -1 };

    if fp_zero(prev_y) {
        // The other end is on the X axis.
        return Ok(if fp_lt(prev_x, 0.0) { 0 } else { y_sign });
    }
    if (y_sign < 0 && fp_lt(prev_y, 0.0)) || (y_sign > 0 && fp_gt(prev_y, 0.0)) {
        // The two ends are on the same side of the X axis.
        return Ok(0);
    }

    // The ends are on the two sides of the X axis.
    if fp_ge(x, 0.0) && fp_gt(prev_x, 0.0) {
        // Both are to the right, so the segment crosses the positive X
        // axis.
        return Ok(2 * y_sign);
    }
    if fp_lt(x, 0.0) && fp_le(prev_x, 0.0) {
        // Both are to the left, so it does not.
        return Ok(0);
    }

    // The segment crosses both axes. The sign of z says on which side of
    // (0,0) it crosses the X axis.
    let z = float8_mi(
        float8_mul(float8_mi(x, prev_x)?, y)?,
        float8_mul(float8_mi(y, prev_y)?, x)?,
    )?;
    if fp_zero(z) {
        return Ok(POINT_ON_POLYGON);
    }
    if (y_sign < 0 && fp_lt(z, 0.0)) || (y_sign > 0 && fp_gt(z, 0.0)) {
        return Ok(0);
    }
    Ok(2 * y_sign)
}

/// `plist_same`: whether two lists of the same count of points have the
/// same points in the same order or in the opposite order, from any first
/// point.
fn plist_same(p1: Points<'_>, p2: Points<'_>) -> bool {
    let npts = p1.len();
    let first = p1.get(0);
    for i in 0..npts {
        // A point of p2 that is equal to the first point of p1.
        if !point_eq_point(&p2.get(i), &first) {
            continue;
        }

        // The other points, forward in p2.
        let mut j = i;
        let forward = (1..npts).all(|ii| {
            j = if j + 1 >= npts { 0 } else { j + 1 };
            point_eq_point(&p2.get(j), &p1.get(ii))
        });
        if forward {
            return true;
        }

        // The other points, backward in p2.
        let mut j = i;
        let backward = (1..npts).all(|ii| {
            j = if j == 0 { npts - 1 } else { j - 1 };
            point_eq_point(&p2.get(j), &p1.get(ii))
        });
        if backward {
            return true;
        }
    }
    false
}

/// `point_add_point`.
fn point_add_point(pt1: &Point, pt2: &Point) -> Result<Point> {
    Ok(Point {
        x: float8_pl(pt1.x, pt2.x)?,
        y: float8_pl(pt1.y, pt2.y)?,
    })
}

/// `point_sub_point`.
fn point_sub_point(pt1: &Point, pt2: &Point) -> Result<Point> {
    Ok(Point {
        x: float8_mi(pt1.x, pt2.x)?,
        y: float8_mi(pt1.y, pt2.y)?,
    })
}

/// `point_mul_point`: the product of two points as complex numbers.
fn point_mul_point(pt1: &Point, pt2: &Point) -> Result<Point> {
    Ok(Point {
        x: float8_mi(float8_mul(pt1.x, pt2.x)?, float8_mul(pt1.y, pt2.y)?)?,
        y: float8_pl(float8_mul(pt1.x, pt2.y)?, float8_mul(pt1.y, pt2.x)?)?,
    })
}

/// `point_div_point`: the quotient of two points as complex numbers.
fn point_div_point(pt1: &Point, pt2: &Point) -> Result<Point> {
    // The C code adds the two squares with float8_pl(), which raises an
    // error when the sum of two finite numbers is infinite. The machine code
    // of PostgreSQL 18.7 for aarch64, which gcc 14.2 made, does not have
    // that test: the sum becomes Infinity and each quotient becomes zero.
    // `select point '(1,1)' / point '(1e154,1e154)'` gives `(0,0)` there.
    // This port gives the answer of that build.
    let div = float8_mul(pt2.x, pt2.x)? + float8_mul(pt2.y, pt2.y)?;
    Ok(Point {
        x: float8_div(
            float8_pl(float8_mul(pt1.x, pt2.x)?, float8_mul(pt1.y, pt2.y)?)?,
            div,
        )?,
        y: float8_div(
            float8_mi(float8_mul(pt1.y, pt2.x)?, float8_mul(pt1.x, pt2.y)?)?,
            div,
        )?,
    })
}

/// `point_eq_point`: whether two points are the same, with `EPSILON`.
fn point_eq_point(pt1: &Point, pt2: &Point) -> bool {
    // With a NaN, only points with the same coordinates are equal.
    if pt1.x.is_nan() || pt1.y.is_nan() || pt2.x.is_nan() || pt2.y.is_nan() {
        return float8_eq(pt1.x, pt2.x) && float8_eq(pt1.y, pt2.y);
    }
    fp_eq(pt1.x, pt2.x) && fp_eq(pt1.y, pt2.y)
}

/// `point_dt`: the distance between two points.
fn point_dt(pt1: &Point, pt2: &Point) -> Result<f64> {
    pg_hypot(float8_mi(pt1.x, pt2.x)?, float8_mi(pt1.y, pt2.y)?)
}

/// `pg_hypot`: the length of the hypotenuse of a right triangle with the
/// sides `x` and `y`. The macro `HYPOT` of `geo_decls.h` is this function.
///
/// The larger number is a factor outside the square root, so the result
/// does not overflow before it is out of range:
/// sqrt(x^2 + y^2) = x * sqrt(1 + (y/x)^2). An infinity with a NaN gives
/// an infinity, as hypot() of C.
///
/// FIXME(pg-fp-contract): C lets a compiler compute a * b + c with one
/// fused instruction, which rounds once, or with two instructions, which
/// round twice. In the reference build of PostgreSQL (gcc on aarch64),
/// `1.0 + (yx * yx)` is one fused instruction (`fmadd`), and this port
/// does the same on every platform. It is the only such expression of
/// `geo_ops.c` there that can change a result: the five others are in
/// `line_construct` on a path whose result is a NaN in both ways. A rule
/// that says which behavior Turso wants would replace this choice.
fn pg_hypot(x: f64, y: f64) -> Result<f64> {
    if x.is_infinite() || y.is_infinite() {
        return Ok(f64::INFINITY);
    }
    if x.is_nan() || y.is_nan() {
        return Ok(f64::NAN);
    }

    // Drop the signs, and make x the larger number.
    let (mut x, mut y) = (x.abs(), y.abs());
    if x < y {
        std::mem::swap(&mut x, &mut y);
    }

    // The hypotenuse is x when y is zero. The test also keeps the division
    // below from a zero divisor, because x is not less than y.
    if y == 0.0 {
        return Ok(x);
    }

    let yx = y / x;
    let result = x * yx.mul_add(yx, 1.0).sqrt();
    if result.is_infinite() {
        return Err(float_overflow_error());
    }
    if result == 0.0 {
        return Err(float_underflow_error());
    }
    Ok(result)
}

/// `result`, or zero when it is negative: the end of the functions that
/// compute a distance as a difference.
fn not_negative(result: f64) -> f64 {
    if result < 0.0 {
        0.0
    } else {
        result
    }
}

/// `float8_min` of `utils/float.h`.
fn float8_min(val1: f64, val2: f64) -> f64 {
    if float8_lt(val1, val2) {
        val1
    } else {
        val2
    }
}

/// `float8_max` of `utils/float.h`.
fn float8_max(val1: f64, val2: f64) -> f64 {
    if float8_gt(val1, val2) {
        val1
    } else {
        val2
    }
}

// The delimiters of the text forms.
const LDELIM: u8 = b'(';
const RDELIM: u8 = b')';
const DELIM: u8 = b',';
/// The delimiters of an open path and of a line segment.
const LDELIM_EP: u8 = b'[';
const RDELIM_EP: u8 = b']';
/// The delimiters of a circle.
const LDELIM_C: u8 = b'<';
const RDELIM_C: u8 = b'>';
/// The delimiters of a line.
const LDELIM_L: u8 = b'{';
const RDELIM_L: u8 = b'}';

/// `enum path_delim`: what `path_encode` writes around the points.
#[derive(Clone, Copy)]
enum PathDelim {
    None,
    Open,
    Closed,
}

/// `line_decode`: reads `A,B,C}` into a line. `s` is the text after the
/// left brace of `str`.
fn line_decode(s: &str, str: &str) -> Result<Line> {
    let fail = || invalid_input_syntax("line", str);
    let mut s = s;
    let mut line = Line::default();
    for (field, delim) in [
        (&mut line.a, DELIM),
        (&mut line.b, DELIM),
        (&mut line.c, RDELIM_L),
    ] {
        *field = single_decode(s, Some(&mut s), "line", str)?;
        if peek(s) != delim {
            return Err(fail());
        }
        s = &s[1..];
    }
    if !skip_spaces(s).is_empty() {
        return Err(fail());
    }
    Ok(line)
}

/// `path_decode`: reads `npts` points from `str` and gives each one to `p`.
/// The result says whether the points are in brackets, which is the form
/// of an open path. `opentype` says whether the type accepts that form.
///
/// With `endptr_p`, the text after the points and their delimiters goes
/// there. Without it, such text is an error.
fn path_decode<'a>(
    str: &'a str,
    opentype: bool,
    npts: usize,
    p: &mut dyn FnMut(Point),
    endptr_p: Option<&mut &'a str>,
    type_name: &str,
    orig_string: &str,
) -> Result<bool> {
    let fail = || invalid_input_syntax(type_name, orig_string);
    let mut depth = 0;

    let mut str = skip_spaces(str);
    let isopen = peek(str) == LDELIM_EP;
    if isopen {
        if !opentype {
            return Err(fail());
        }
        depth += 1;
        str = &str[1..];
    } else if peek(str) == LDELIM {
        // A left parenthesis is around all the points when another one
        // follows it, or when it is the only one of the text. If not, it
        // is around the first point.
        let cp = skip_spaces(&str[1..]);
        if peek(cp) == LDELIM || str.rfind(char::from(LDELIM)) == Some(0) {
            depth += 1;
            str = cp;
        }
    }

    for _ in 0..npts {
        let point = pair_decode(str, Some(&mut str), type_name, orig_string)?;
        if peek(str) == DELIM {
            str = &str[1..];
        }
        p(point);
    }

    while depth > 0 {
        if peek(str) == RDELIM || (peek(str) == RDELIM_EP && isopen && depth == 1) {
            depth -= 1;
            str = skip_spaces(&str[1..]);
        } else {
            return Err(fail());
        }
    }

    match endptr_p {
        Some(endptr_p) => *endptr_p = str,
        None if !str.is_empty() => return Err(fail()),
        None => {}
    }
    Ok(isopen)
}

/// `path_encode`: the text of points, each one in parentheses, with commas
/// between them and the delimiters of `path_delim` around them.
fn path_encode(
    path_delim: PathDelim,
    pt: impl Iterator<Item = Point>,
    extra_float_digits: i32,
) -> String {
    let mut str = String::new();
    match path_delim {
        PathDelim::Closed => str.push(char::from(LDELIM)),
        PathDelim::Open => str.push(char::from(LDELIM_EP)),
        PathDelim::None => {}
    }
    for (i, pt) in pt.enumerate() {
        if i > 0 {
            str.push(char::from(DELIM));
        }
        str.push(char::from(LDELIM));
        pair_encode(pt.x, pt.y, &mut str, extra_float_digits);
        str.push(char::from(RDELIM));
    }
    match path_delim {
        PathDelim::Closed => str.push(char::from(RDELIM)),
        PathDelim::Open => str.push(char::from(RDELIM_EP)),
        PathDelim::None => {}
    }
    str
}

/// `pair_decode`: reads `x,y` or `(x,y)` from the start of `str`. See
/// [path_decode] for `endptr_p`.
fn pair_decode<'a>(
    str: &'a str,
    endptr_p: Option<&mut &'a str>,
    type_name: &str,
    orig_string: &str,
) -> Result<Point> {
    let fail = || invalid_input_syntax(type_name, orig_string);

    let mut str = skip_spaces(str);
    let has_delim = peek(str) == LDELIM;
    if has_delim {
        str = &str[1..];
    }

    let x = single_decode(str, Some(&mut str), type_name, orig_string)?;
    if peek(str) != DELIM {
        return Err(fail());
    }
    str = &str[1..];
    let y = single_decode(str, Some(&mut str), type_name, orig_string)?;

    if has_delim {
        if peek(str) != RDELIM {
            return Err(fail());
        }
        str = skip_spaces(&str[1..]);
    }

    match endptr_p {
        Some(endptr_p) => *endptr_p = str,
        None if !str.is_empty() => return Err(fail()),
        None => {}
    }
    Ok(Point { x, y })
}

/// `pair_encode`.
fn pair_encode(x: f64, y: f64, str: &mut String, extra_float_digits: i32) {
    single_encode(x, str, extra_float_digits);
    str.push(char::from(DELIM));
    single_encode(y, str, extra_float_digits);
}

/// `single_decode`: reads a number from the start of `num`. The text after
/// the number and after the white space that follows it goes to
/// `endptr_p`.
fn single_decode<'a>(
    num: &'a str,
    endptr_p: Option<&mut &'a str>,
    type_name: &str,
    orig_string: &str,
) -> Result<f64> {
    float8in_internal(num, endptr_p, type_name, orig_string)
}

/// `single_encode`.
fn single_encode(x: f64, str: &mut String, extra_float_digits: i32) {
    str.push_str(&float8out_internal(x, extra_float_digits));
}

/// `pair_count`: the count of points of a text with `delim` between its
/// numbers, or -1 when the count of delimiters is not odd. `((1,2),(3,4))`
/// and `(1,3,2,4)` have two points.
fn pair_count(s: &str, delim: u8) -> i32 {
    let ndelim = s.matches(char::from(delim)).count();
    if ndelim % 2 == 1 {
        i32::try_from(ndelim.div_ceil(2)).expect("a text is shorter than 2^31 bytes")
    } else {
        -1
    }
}

/// The error of an input function for a text that is not a value of the
/// type.
fn invalid_input_syntax(type_name: &str, orig_string: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_TEXT_REPRESENTATION,
        format!("invalid input syntax for type {type_name}: \"{orig_string}\""),
    )
}

/// The first byte of `s`, or the NUL that ends a C string.
fn peek(s: &str) -> u8 {
    s.as_bytes().first().copied().unwrap_or(0)
}

/// `s` without the white space of C's `isspace` at its start.
fn skip_spaces(s: &str) -> &str {
    let spaces = s.bytes().take_while(|byte| isspace(*byte)).count();
    &s[spaces..]
}

/// `sizeof(Point)` in C.
const SIZEOF_POINT: i32 = 16;
/// `offsetof(PATH, p)` in C: the bytes of a path before its points.
const PATH_OFFSET_OF_P: i32 = 16;
/// `offsetof(POLYGON, p)` in C: the bytes of a polygon before its points.
const POLYGON_OFFSET_OF_P: i32 = 40;

/// The tests of `path_in`, `poly_in` and `circle_poly` for a count of
/// points that is too large. `npts` is positive. `offset_of_p` is the
/// count of bytes of the C struct before its points.
///
/// The limits are those of the C structs, which are not the stored forms
/// of this module, so that the same values are errors.
fn check_point_count(npts: i32, offset_of_p: i32) -> Result<usize> {
    // C computes the two sizes as an int and then tests for an overflow.
    let base_size = SIZEOF_POINT.wrapping_mul(npts);
    let size = offset_of_p.wrapping_add(base_size);
    if base_size / npts != SIZEOF_POINT || size <= base_size {
        return Err(too_many_points());
    }
    palloc(size as u64)?;
    Ok(usize::try_from(npts).expect("a positive count"))
}

/// The tests of `path_add` for a path that is too large.
fn check_path_add_point_count(npts1: usize, npts2: usize) -> Result<()> {
    // No stored path has as many points as an int can count.
    let npts = i32::try_from(npts1 + npts2).expect("the count of points is an int32");
    let base_size = SIZEOF_POINT.wrapping_mul(npts);
    let size = PATH_OFFSET_OF_P.wrapping_add(base_size);
    if base_size / SIZEOF_POINT != npts || size <= base_size {
        return Err(too_many_points());
    }
    palloc(size as u64)
}

fn too_many_points() -> LimboError {
    ereport(ERRCODE_PROGRAM_LIMIT_EXCEEDED, "too many points requested")
}

/// Reads the count of points of the binary form of a `path` or a
/// `polygon`, with the tests of `path_recv` and `poly_recv`.
fn recv_point_count(buf: &mut Message<'_>, offset_of_p: i32, type_name: &str) -> Result<usize> {
    // The wire value is an int32.
    let npts = buf.pq_getmsgint32()? as i32;
    if npts <= 0 || npts >= (i32::MAX - offset_of_p) / SIZEOF_POINT {
        return Err(ereport(
            ERRCODE_INVALID_BINARY_REPRESENTATION,
            format!("invalid number of points in external \"{type_name}\" value"),
        ));
    }
    // C allocates the value before it reads the points.
    palloc((offset_of_p + SIZEOF_POINT * npts) as u64)?;
    Ok(usize::try_from(npts).expect("a positive count"))
}

/// Reads `npts` points of a binary form and adds them to the bytes of a
/// stored path or polygon.
fn recv_points(buf: &mut Message<'_>, npts: usize, bytes: &mut Vec<u8>) -> Result<()> {
    for _ in 0..npts {
        let x = pq_getmsgfloat8(buf)?;
        let y = pq_getmsgfloat8(buf)?;
        push_point(bytes, Point { x, y });
    }
    Ok(())
}

/// `pq_getmsgfloat8`: a `float8` in network byte order.
fn pq_getmsgfloat8(buf: &mut Message<'_>) -> Result<f64> {
    let bytes = buf.pq_getmsgbytes(FLOAT8_LEN)?;
    Ok(f64::from_be_bytes(
        bytes.try_into().expect("the 8 bytes of a float8"),
    ))
}

/// Adds the count of points as an int32 and then the points to a binary
/// form: `pq_sendint32` and `pq_sendfloat8`.
fn send_points(buf: &mut Vec<u8>, points: Points<'_>) {
    let npts = i32::try_from(points.len()).expect("the count of points is an int32");
    buf.extend_from_slice(&npts.to_be_bytes());
    for point in points.iter() {
        buf.extend_from_slice(&point.x.to_be_bytes());
        buf.extend_from_slice(&point.y.to_be_bytes());
    }
}

/// The binary form of a value that is some numbers: `pq_sendfloat8` for
/// each one.
fn send_floats(floats: &[f64]) -> Value {
    let mut buf = Vec::with_capacity(floats.len() * FLOAT8_LEN);
    for float in floats {
        buf.extend_from_slice(&float.to_be_bytes());
    }
    datum::bytea(buf)
}

/// The setting `extra_float_digits`, which is a global variable in C.
fn extra_float_digits(call: &Call<'_>) -> i32 {
    match call.session().setting("extra_float_digits") {
        Some(value) => value
            .parse()
            .expect("extra_float_digits is an integer setting"),
        // The value that PostgreSQL starts with.
        None => 1,
    }
}
