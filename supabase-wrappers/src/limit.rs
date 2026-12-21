use crate::interface::Limit;
use pgrx::{FromDatum, is_a, pg_sys};

unsafe fn list_length(list: *mut pg_sys::List) -> usize {
    if list.is_null() {
        0
    } else {
        unsafe { (*list).length as usize }
    }
}

// extract limit
//
// The LIMIT belongs to the whole query, not to this scan, so it is only pushed
// down when nothing above the scan can drop, add or reorder rows: the foreign
// table is the only relation, every restriction clause was pushed down as a
// qual, every ORDER BY key was pushed down as a sort, and the query has no
// grouping, aggregates, window functions, DISTINCT or set-returning
// functions in the target list.
pub(crate) unsafe fn extract_limit(
    root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    _baserel_id: pg_sys::Oid,
    pushed_quals: usize,
    pushed_sorts: usize,
) -> Option<Limit> {
    unsafe {
        let parse = (*root).parse;

        if !(*parse).groupClause.is_null()
            || !(*parse).groupingSets.is_null()
            || !(*parse).havingQual.is_null()
            || (*parse).hasAggs
            || (*parse).hasWindowFuncs
            || (*parse).hasTargetSRFs
            || !(*parse).distinctClause.is_null()
        {
            return None;
        }

        // a join or any other relation in the query consumes this scan's rows
        if pg_sys::bms_membership((*root).all_baserels) != pg_sys::BMS_Membership::BMS_SINGLETON {
            return None;
        }

        // a restriction clause that was not pushed down is evaluated locally,
        // after the remote side has already stopped at the limit
        if pushed_quals != list_length((*baserel).baserestrictinfo) {
            return None;
        }

        // an ORDER BY key that was not pushed down is sorted locally, after the
        // remote side has already picked which rows to return
        if pushed_sorts != list_length((*root).query_pathkeys) {
            return None;
        }

        // only push down constant LIMITs that are not NULL
        let limit_count = (*parse).limitCount as *mut pg_sys::Const;
        if limit_count.is_null()
            || !is_a(limit_count as *mut pg_sys::Node, pg_sys::NodeTag::T_Const)
        {
            return None;
        }

        let mut limit = Limit::default();

        let count = i64::from_polymorphic_datum(
            (*limit_count).constvalue,
            (*limit_count).constisnull,
            (*limit_count).consttype,
        )?;
        limit.count = count;

        // only consider OFFSETS that are non-NULL constants
        let limit_offset = (*parse).limitOffset as *mut pg_sys::Const;
        if !limit_offset.is_null()
            && is_a(limit_offset as *mut pg_sys::Node, pg_sys::NodeTag::T_Const)
            && let Some(offset) = i64::from_polymorphic_datum(
                (*limit_offset).constvalue,
                (*limit_offset).constisnull,
                (*limit_offset).consttype,
            )
        {
            limit.offset = offset;
        }

        Some(limit)
    }
}
