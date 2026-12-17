#include "pg_query_outfuncs.h"

#include "postgres.h"

#include <ctype.h>

#include "access/relation.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "nodes/value.h"
#include "utils/datum.h"
#include "miscadmin.h"

#include "plpgsql.h"

#include "pg_query_json_helper.c"

#define OUT_TYPE(typename, typename_c) StringInfo

#define OUT_NODE(typename, typename_c, typename_underscore, typename_underscore_upcase, typename_cast, fldname) \
  { \
    WRITE_NODE_TYPE(CppAsString(typename)); \
    _out##typename_c(out, (const typename_cast *) obj); \
  }

/* Write the label for the node type */
#define WRITE_NODE_TYPE(nodelabel) \
	appendStringInfoString(out, "\"" nodelabel "\":{")

/*
 * NOTE: These macros are invoked from the generated pg_query_outfuncs_defs.c /
 * _conds.c, which are shared with the protobuf (upb) backend. That backend needs
 * the enclosing message type to build its accessor names, so every WRITE_ macro
 * receives it as a leading `msgtype` argument. The JSON backend writes by field
 * name and simply ignores `msgtype`.
 */

/* Write an integer field */
#define WRITE_INT_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != 0) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":%d,", node->fldname); \
	}

/* Write an unsigned integer field */
#define WRITE_UINT_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != 0) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":%u,", node->fldname); \
	}

/* Write an unsigned integer field */
#define WRITE_UINT64_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != 0) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":" UINT64_FORMAT ",", node->fldname); \
	}

/* Write a long-integer field */
#define WRITE_LONG_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != 0) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":%ld,", node->fldname); \
	}

/* Write a char field (ie, one ascii character) */
#define WRITE_CHAR_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != 0) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":\"%c\",", node->fldname); \
	}

/* Write an enumerated-type field */
#define WRITE_ENUM_FIELD(msgtype, enumtype, outname, outname_json, fldname) \
	appendStringInfo(out, "\"" CppAsString(outname_json) "\":\"%s\",", \
					 _enumToString##enumtype(node->fldname));

/* Write a float field */
#define WRITE_FLOAT_FIELD(msgtype, outname, outname_json, fldname) \
	appendStringInfo(out, "\"" CppAsString(outname_json) "\":%f,", node->fldname)

/* Write a boolean field */
#define WRITE_BOOL_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":%s,", \
					 	booltostr(node->fldname)); \
	}

/* Write a character-string (possibly NULL) field
 *
 * Empty strings are skipped intentionally: the protobuf representation
 * cannot distinguish "" from an absent field for proto3 scalar strings, so
 * after a protobuf round-trip an empty value comes back as NULL. Omitting
 * empty strings here keeps the JSON output consistent with that behavior
 * (e.g. "COMMENT ON ... IS ''" matches "IS NULL" semantically and in PG).
 */
#define WRITE_STRING_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != NULL && node->fldname[0] != '\0') { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":"); \
	 	_outToken(out, node->fldname); \
	 	appendStringInfo(out, ","); \
	}

#define WRITE_LIST_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != NULL) { \
		const ListCell *lc; \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":"); \
		appendStringInfoChar(out, '['); \
		foreach(lc, node->fldname) { \
			if (lfirst(lc) == NULL) \
				appendStringInfoString(out, "{}"); \
			else \
				_outNode(out, lfirst(lc)); \
			if (lnext(node->fldname, lc)) \
				appendStringInfoString(out, ","); \
		} \
		 appendStringInfo(out, "],"); \
    }

#define WRITE_NODE_FIELD(msgtype, outname, outname_json, fldname) \
	if (true) { \
		 appendStringInfo(out, "\"" CppAsString(outname_json) "\":"); \
	     _outNode(out, &node->fldname); \
		 appendStringInfo(out, ","); \
  	}

#define WRITE_NODE_PTR_FIELD(msgtype, outname, outname_json, fldname) \
	if (node->fldname != NULL) { \
		 appendStringInfo(out, "\"" CppAsString(outname_json) "\":"); \
		 _outNode(out, node->fldname); \
		 appendStringInfo(out, ","); \
	}

#define WRITE_SPECIFIC_NODE_FIELD(msgtype, typename, typename_underscore, outname, outname_json, fldname) \
	{ \
    	appendStringInfo(out, "\"" CppAsString(outname_json) "\":{"); \
    	_out##typename(out, &node->fldname); \
		removeTrailingDelimiter(out); \
 		appendStringInfo(out, "},"); \
  	}

/*
 * This recurses into _out##typename directly, bypassing the stack depth check
 * in _outNode, so check here (e.g. a long UNION chain nests SelectStmt in
 * SelectStmt without ever going through _outNode).
 */
#define WRITE_SPECIFIC_NODE_PTR_FIELD(msgtype, typename, typename_underscore, outname, outname_json, fldname) \
	if (node->fldname != NULL) { \
		 check_stack_depth(); \
		 appendStringInfo(out, "\"" CppAsString(outname_json) "\":{"); \
	   	 _out##typename(out, node->fldname); \
		 removeTrailingDelimiter(out); \
 		 appendStringInfo(out, "},"); \
	}

#define WRITE_BITMAPSET_FIELD(msgtype, outname, outname_json, fldname) \
	if (!bms_is_empty(node->fldname)) \
	{ \
		int x = 0; \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":["); \
		while ((x = bms_next_member(node->fldname, x)) >= 0) \
			appendStringInfo(out, "%d,", x); \
		removeTrailingDelimiter(out); \
		appendStringInfo(out, "],"); \
	}

static void _outNode(StringInfo out, const void *obj);

static void
_outList(StringInfo out, const List *node)
{
	const ListCell *lc;

	appendStringInfo(out, "\"items\":");
	appendStringInfoChar(out, '[');

	foreach(lc, node)
	{
		if (lfirst(lc) == NULL)
			appendStringInfoString(out, "{}");
		else
			_outNode(out, lfirst(lc));

		if (lnext(node, lc))
			appendStringInfoString(out, ",");
	}

	appendStringInfoChar(out, ']');
	appendStringInfo(out, ",");
}

static void
_outIntList(StringInfo out, const List *node)
{
	const ListCell *lc;

	appendStringInfo(out, "\"items\":");
	appendStringInfoChar(out, '[');

	foreach(lc, node)
	{
		appendStringInfo(out, "%d", lfirst_int(lc));

		if (lnext(node, lc))
			appendStringInfoString(out, ",");
	}

	appendStringInfoChar(out, ']');
	appendStringInfo(out, ",");
}

static void
_outOidList(StringInfo out, const List *node)
{
	const ListCell *lc;

	appendStringInfo(out, "\"items\":");
	appendStringInfoChar(out, '[');

	foreach(lc, node)
	{
		appendStringInfo(out, "%u", lfirst_oid(lc));

		if (lnext(node, lc))
			appendStringInfoString(out, ",");
	}

	appendStringInfoChar(out, ']');
	appendStringInfo(out, ",");
}

static void
_outInteger(StringInfo out, const Integer *node)
{
	/* Don't output anything if the value is the default (0), to match
	 * protobuf's behavior. */
	if (node->ival != 0)
		appendStringInfo(out, "\"ival\":%d", node->ival);
}

static void
_outBoolean(StringInfo out, const Boolean *node)
{
	appendStringInfo(out, "\"boolval\":%s", booltostr(node->boolval));
}

static void
_outFloat(StringInfo out, const Float *node)
{
	appendStringInfo(out, "\"fval\":");
	_outToken(out, node->fval);
}

static void
_outString(StringInfo out, const String *node)
{
	appendStringInfo(out, "\"sval\":");
	_outToken(out, node->sval);
}

static void
_outBitString(StringInfo out, const BitString *node)
{
	appendStringInfo(out, "\"bsval\":");
	_outToken(out, node->bsval);
}

static void
_outAConst(StringInfo out, const A_Const *node)
{
	if (node->isnull) {
		appendStringInfo(out, "\"isnull\":true");
	} else {
		switch (node->val.node.type) {
			case T_Integer:
				appendStringInfoString(out, "\"ival\":{");
				_outInteger(out, &node->val.ival);
				appendStringInfoChar(out, '}');
				break;
			case T_Float:
				appendStringInfoString(out, "\"fval\":{");
				_outFloat(out, &node->val.fval);
				appendStringInfoChar(out, '}');
				break;
			case T_Boolean:
				appendStringInfo(out, "\"boolval\":{%s}", node->val.boolval.boolval ? "\"boolval\":true" : "");
				break;
			case T_String:
				appendStringInfoString(out, "\"sval\":{");
				_outString(out, &node->val.sval);
				appendStringInfoChar(out, '}');
				break;
			case T_BitString:
				appendStringInfoString(out, "\"bsval\":{");
				_outBitString(out, &node->val.bsval);
				appendStringInfoChar(out, '}');
				break;

			// Unreachable, A_Const cannot contain any other nodes.
			default:
				Assert(false);
		}
	}

	appendStringInfo(out, ",\"location\":%d", node->location);
}

#include "pg_query_enum_defs.c"
#include "pg_query_outfuncs_defs.c"

static void
_outNode(StringInfo out, const void *obj)
{
	check_stack_depth();

	if (obj == NULL)
	{
		appendStringInfoString(out, "null");
	}
	else
	{
		appendStringInfoChar(out, '{');
		switch (nodeTag(obj))
		{
			#include "pg_query_outfuncs_conds.c"

			default:
				elog(WARNING, "could not dump unrecognized node type: %d",
					 (int) nodeTag(obj));

				appendStringInfo(out, "}");
				return;
		}
		removeTrailingDelimiter(out);
		appendStringInfo(out, "}}");
	}
}

/*
 * PL/pgSQL parse trees
 *
 * The generated pg_query_outfuncs_plpgsql_defs.c uses the WRITE_*_FIELD macros
 * above plus the following, for the things PL/pgSQL structs have and parse
 * nodes don't (see the plpgsql section of scripts/node_support/overrides.pl).
 */

/* dno of a referenced variable, or -1 if there is none */
#define PLPGSQL_DATUM_DNO(d) \
	((d) != NULL ? ((const PLpgSQL_datum *) (d))->dno : -1)

/* Dispatch case of a cmd_type / dtype switch: the concrete struct, wrapped in
 * its type name like a parse node */
#define OUT_PLPGSQL_NODE(wrapper, typename, fldname) \
	{ \
		WRITE_NODE_TYPE(CppAsString(typename)); \
		_out##typename(out, (const typename *) node); \
		removeTrailingDelimiter(out); \
		appendStringInfoString(out, "},"); \
	}

#define WRITE_PLPGSQL_DATUM_REF_FIELD(msgtype, outname, outname_json, fldname) \
	if (PLPGSQL_DATUM_DNO(node->fldname) != 0) { \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":%d,", PLPGSQL_DATUM_DNO(node->fldname)); \
	}

/* List of elemtype structs (or of a dispatch wrapper type, in which case each
 * element gets its type name wrapper) */
#define WRITE_PLPGSQL_LIST_FIELD(msgtype, elemtype, outname, outname_json, fldname) \
	if (node->fldname != NULL) { \
		const ListCell *lc; \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":["); \
		foreach(lc, node->fldname) { \
			appendStringInfoChar(out, '{'); \
			_out##elemtype(out, (const elemtype *) lfirst(lc)); \
			removeTrailingDelimiter(out); \
			appendStringInfoChar(out, '}'); \
			if (lnext(node->fldname, lc)) \
				appendStringInfoChar(out, ','); \
		} \
		appendStringInfoString(out, "],"); \
	}

#define WRITE_PLPGSQL_PTR_ARRAY_FIELD(msgtype, elemtype, outname, outname_json, fldname, countfld) \
	if (node->countfld > 0) { \
		int i; \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":["); \
		for (i = 0; i < node->countfld; i++) { \
			appendStringInfoChar(out, '{'); \
			_out##elemtype(out, (const elemtype *) node->fldname[i]); \
			removeTrailingDelimiter(out); \
			appendStringInfoChar(out, '}'); \
			if (i + 1 < node->countfld) \
				appendStringInfoChar(out, ','); \
		} \
		appendStringInfoString(out, "],"); \
	}

#define WRITE_PLPGSQL_INT_ARRAY_FIELD(msgtype, outname, outname_json, fldname, countfld) \
	if (node->countfld > 0) { \
		int i; \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":["); \
		for (i = 0; i < node->countfld; i++) { \
			appendStringInfo(out, "%d", node->fldname[i]); \
			if (i + 1 < node->countfld) \
				appendStringInfoChar(out, ','); \
		} \
		appendStringInfoString(out, "],"); \
	}

#define WRITE_PLPGSQL_LINKED_LIST_FIELD(msgtype, elemtype, outname, outname_json, fldname, nextfld) \
	if (node->fldname != NULL) { \
		const elemtype *e; \
		appendStringInfo(out, "\"" CppAsString(outname_json) "\":["); \
		for (e = node->fldname; e != NULL; e = e->nextfld) { \
			appendStringInfoChar(out, '{'); \
			_out##elemtype(out, e); \
			removeTrailingDelimiter(out); \
			appendStringInfoChar(out, '}'); \
			if (e->nextfld != NULL) \
				appendStringInfoChar(out, ','); \
		} \
		appendStringInfoString(out, "],"); \
	}

#define WRITE_PLPGSQL_CUSTOM_FIELD(msgtype, outname, outname_json, fldname) \
	_out##msgtype##_##fldname(out, node);

/* PLpgSQL_row.fieldnames[] / varnos[], zipped into a list of PLpgSQL_row_field */
static void
_outPLpgSQL_row_fieldnames(StringInfo out, const PLpgSQL_row *node)
{
	int			i;

	if (node->nfields <= 0)
		return;

	appendStringInfoString(out, "\"fields\":[");
	for (i = 0; i < node->nfields; i++)
	{
		appendStringInfoChar(out, '{');
		if (node->fieldnames[i] != NULL && node->fieldnames[i][0] != '\0')
		{
			appendStringInfoString(out, "\"name\":");
			_outToken(out, node->fieldnames[i]);
			appendStringInfoChar(out, ',');
		}
		if (node->varnos[i] != 0)
			appendStringInfo(out, "\"varno\":%d,", node->varnos[i]);
		removeTrailingDelimiter(out);
		appendStringInfoChar(out, '}');
		if (i + 1 < node->nfields)
			appendStringInfoChar(out, ',');
	}
	appendStringInfoString(out, "],");
}

#include "pg_query_outfuncs_plpgsql_defs.c"

char *
pg_query_node_to_json(const void *obj)
{
	StringInfoData out;

	initStringInfo(&out);
	_outNode(&out, obj);

	return out.data;
}

char *
pg_query_nodes_to_json(const void *obj)
{
	StringInfoData out;
	const ListCell *lc;

	initStringInfo(&out);

	if (obj == NULL) /* Make sure we generate valid JSON for empty queries */
	{
		appendStringInfo(&out, "{\"version\":%d,\"stmts\":[]}", PG_VERSION_NUM);
	}
	else
	{
		appendStringInfoString(&out, "{");
		appendStringInfo(&out, "\"version\":%d,", PG_VERSION_NUM);
		appendStringInfoString(&out, "\"stmts\":");
		appendStringInfoChar(&out, '[');

		foreach(lc, obj)
		{
			appendStringInfoChar(&out, '{');
			_outRawStmt(&out, lfirst(lc));
			removeTrailingDelimiter(&out);
			appendStringInfoChar(&out, '}');

			if (lnext(obj, lc))
				appendStringInfoString(&out, ",");
		}

		appendStringInfoChar(&out, ']');
		appendStringInfoString(&out, "}");
	}

	return out.data;
}

char *
pg_query_plpgsql_to_json(const void *funcs)
{
	StringInfoData out;
	const ListCell *lc;

	initStringInfo(&out);

	appendStringInfo(&out, "{\"version\":%d,\"functions\":[", PG_VERSION_NUM);

	foreach(lc, (const List *) funcs)
	{
		const PgQueryPlpgsqlRawFunction *raw_func = (const PgQueryPlpgsqlRawFunction *) lfirst(lc);

		/* PLpgSQLRawFunction */
		appendStringInfoChar(&out, '{');
		if (raw_func->func != NULL)
		{
			appendStringInfoString(&out, "\"function\":{");
			_outPLpgSQL_function(&out, raw_func->func);
			removeTrailingDelimiter(&out);
			appendStringInfoString(&out, "},");
		}
		if (raw_func->stmt_location != 0)
			appendStringInfo(&out, "\"stmt_location\":%d,", raw_func->stmt_location);
		if (raw_func->stmt_len != 0)
			appendStringInfo(&out, "\"stmt_len\":%d,", raw_func->stmt_len);
		removeTrailingDelimiter(&out);
		appendStringInfoChar(&out, '}');

		if (lnext((const List *) funcs, lc))
			appendStringInfoChar(&out, ',');
	}

	appendStringInfoString(&out, "]}");

	return out.data;
}
