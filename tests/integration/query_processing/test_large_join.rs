//! The search of the join order of a join of more than 12 tables.
//!
//! The tables of the test have no rows. The statistics of `sqlite_stat1`
//! give their sizes.

use crate::assertions::AssertQueryPlan;
use crate::common::{limbo_exec_rows, TempDatabase};
use asserting::prelude::*;

/// Query 33a of the Join Order Benchmark, with the statistics of its data.
/// The join has 14 tables.
///
/// The greedy plan of the search starts with `kind_type`. No join order in
/// which a table moves at most two places from its place in that plan costs
/// much less. A join order that starts with `link_type` costs less than half
/// of it. The search finds that order only when one of its stages lets a
/// table move three places.
#[test]
fn large_join_gets_the_plan_that_a_wide_band_leads_to() {
    let database = TempDatabase::new_empty();
    let connection = database.connect_limbo();
    for statement in [
        "CREATE TABLE company_name(id INTEGER NOT NULL PRIMARY KEY, name TEXT NOT NULL,
            country_code VARCHAR(255), imdb_id INTEGER, name_pcode_nf VARCHAR(5),
            name_pcode_sf VARCHAR(5), md5sum VARCHAR(32))",
        "CREATE TABLE info_type(id INTEGER NOT NULL PRIMARY KEY, info VARCHAR(32) NOT NULL)",
        "CREATE TABLE kind_type(id INTEGER NOT NULL PRIMARY KEY, kind VARCHAR(15) NOT NULL)",
        "CREATE TABLE link_type(id INTEGER NOT NULL PRIMARY KEY, link VARCHAR(32) NOT NULL)",
        "CREATE TABLE movie_companies(id INTEGER NOT NULL PRIMARY KEY, movie_id INTEGER NOT NULL,
            company_id INTEGER NOT NULL, company_type_id INTEGER NOT NULL, note TEXT)",
        "CREATE TABLE movie_info_idx(id INTEGER NOT NULL PRIMARY KEY, movie_id INTEGER NOT NULL,
            info_type_id INTEGER NOT NULL, info TEXT NOT NULL, note TEXT)",
        "CREATE TABLE movie_link(id INTEGER NOT NULL PRIMARY KEY, movie_id INTEGER NOT NULL,
            linked_movie_id INTEGER NOT NULL, link_type_id INTEGER NOT NULL)",
        "CREATE TABLE title(id INTEGER NOT NULL PRIMARY KEY, title TEXT NOT NULL,
            imdb_index VARCHAR(12), kind_id INTEGER NOT NULL, production_year INTEGER,
            imdb_id INTEGER, phonetic_code VARCHAR(5), episode_of_id INTEGER, season_nr INTEGER,
            episode_nr INTEGER, series_years VARCHAR(49), md5sum VARCHAR(32))",
        "CREATE INDEX company_id_movie_companies ON movie_companies(company_id)",
        "CREATE INDEX company_type_id_movie_companies ON movie_companies(company_type_id)",
        "CREATE INDEX info_type_id_movie_info_idx ON movie_info_idx(info_type_id)",
        "CREATE INDEX kind_id_title ON title(kind_id)",
        "CREATE INDEX link_type_id_movie_link ON movie_link(link_type_id)",
        "CREATE INDEX linked_movie_id_movie_link ON movie_link(linked_movie_id)",
        "CREATE INDEX movie_id_movie_companies ON movie_companies(movie_id)",
        "CREATE INDEX movie_id_movie_info_idx ON movie_info_idx(movie_id)",
        "CREATE INDEX movie_id_movie_link ON movie_link(movie_id)",
        "ANALYZE",
        "DELETE FROM sqlite_stat1",
        "INSERT INTO sqlite_stat1(tbl, idx, stat) VALUES
            ('company_name', NULL, '234997'),
            ('info_type', NULL, '113'),
            ('kind_type', NULL, '7'),
            ('link_type', NULL, '18'),
            ('movie_companies', 'company_id_movie_companies', '2609129 12'),
            ('movie_companies', 'company_type_id_movie_companies', '2609129 1304565'),
            ('movie_companies', 'movie_id_movie_companies', '2609129 3'),
            ('movie_info_idx', 'info_type_id_movie_info_idx', '1380035 276007'),
            ('movie_info_idx', 'movie_id_movie_info_idx', '1380035 4'),
            ('movie_link', 'link_type_id_movie_link', '29997 1875'),
            ('movie_link', 'linked_movie_id_movie_link', '29997 2'),
            ('movie_link', 'movie_id_movie_link', '29997 5'),
            ('title', 'kind_id_title', '2528312 421386')",
        "ANALYZE sqlite_schema",
    ] {
        limbo_exec_rows(&connection, statement);
    }
    assert_that!(limbo_exec_rows(
        &connection,
        "EXPLAIN QUERY PLAN
         SELECT MIN(cn1.name), MIN(cn2.name), MIN(mi_idx1.info), MIN(mi_idx2.info),
                MIN(t1.title), MIN(t2.title)
         FROM company_name AS cn1, company_name AS cn2, info_type AS it1, info_type AS it2,
              kind_type AS kt1, kind_type AS kt2, link_type AS lt, movie_companies AS mc1,
              movie_companies AS mc2, movie_info_idx AS mi_idx1, movie_info_idx AS mi_idx2,
              movie_link AS ml, title AS t1, title AS t2
         WHERE cn1.country_code = '[us]'
           AND it1.info = 'rating'
           AND it2.info = 'rating'
           AND kt1.kind IN ('tv series')
           AND kt2.kind IN ('tv series')
           AND lt.link IN ('sequel', 'follows', 'followed by')
           AND mi_idx2.info < '3.0'
           AND t2.production_year BETWEEN 2005 AND 2008
           AND lt.id = ml.link_type_id
           AND t1.id = ml.movie_id
           AND t2.id = ml.linked_movie_id
           AND it1.id = mi_idx1.info_type_id
           AND t1.id = mi_idx1.movie_id
           AND kt1.id = t1.kind_id
           AND cn1.id = mc1.company_id
           AND t1.id = mc1.movie_id
           AND ml.movie_id = mi_idx1.movie_id
           AND ml.movie_id = mc1.movie_id
           AND mi_idx1.movie_id = mc1.movie_id
           AND it2.id = mi_idx2.info_type_id
           AND t2.id = mi_idx2.movie_id
           AND kt2.id = t2.kind_id
           AND cn2.id = mc2.company_id
           AND t2.id = mc2.movie_id
           AND ml.linked_movie_id = mi_idx2.movie_id
           AND ml.linked_movie_id = mc2.movie_id
           AND mi_idx2.movie_id = mc2.movie_id"
    ))
    .scans_table("link_type")
    .has_step_containing("SEARCH ml USING INDEX link_type_id_movie_link");
}
